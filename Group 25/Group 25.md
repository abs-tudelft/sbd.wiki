# <span id="a__ET4310_Lab_2_Spark_performance_optimisation"><span></span></span>ET4310 Lab 2 Spark performance optimisation

<span class="T1">Victor Daniel Cadena  
Marc van der Meide  
23-10-2018  
ET4310 Lab2</span>

In this short blogpost, we will share our implementation and results of
the Lab 2 assignment.

To update the performance of our Spark implementation, we\`ve utilised
two methods, first, we optimised the RDD implementation by using Kryo,
after which, we tuned the Spark configuration.

In implementing Kryo, we analysed the performance of the standard RDD
and Dataframe implentations. For this, a cluster of 2x m4.large nodes
and a m1.medium master node were used. This was done on three sets of
data, a small, medium and large set. The sets were 121 MB, 22.6 GB and
165.1 GB repectively. On the largest set, we also ran the Kryo
implementation as a comparisson. Figure 1 shows the speed in GB/minute
of the datasets and
implemenations.

<div class="Standard">

<div id="Image2" class="fr2" style="height:8.488cm;width:14.055cm; padding:0;  float:left; position:relative; left:0,048cm; top:0cm; ">

![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2025/Fig1.png)

</div>

</div>

<div style="clear:both; line-height:0; width:0; height:0; margin:0; padding:0;">

 

</div>

<span class="T2"></span>

<span class="T2"></span>

<span class="T2"></span>

<span class="T2"></span>

<span class="T2"></span>

<span class="T2"></span>

<span class="T2"></span>

<span class="T2"></span>

<span class="T2"></span>

<span class="T2"></span>

<span class="T2"></span>

<span class="T2">Figure 1 – Scaling of the different implementations on
the three sets. Speed is given in GB/min to compare scaling over the set
sizes</span>

From analysing this figure, we can see that the speed of the RDD
implentation that the overhead is less than that of tbhe dataframe, but
the speed is also lower. This becomes evident by the non linear speed
with the larger data sets. The Dataframe implementation is more
consistent overall.

The implementation of Kryo shows a nice increase in processing speed
compared to the two other implementations. A major factor in this was
the eventual size of the data, the shuffle was decreased from 8.1 to 1.6
GB between the RDD implementation and the Kryo implementation. Due to
this nice decrease in shuffle size and the overall speed increase, we
decided to use this implementation to analyse the full dataset.

An analysis of the full dataset was done twice, once with and once
without further optimisations of the Spark configuration. This was done
on a cluster of 20x c4.8xlarge nodes. The implementation before
optimisation was tested for network speed. The theorethical maximum
speed was 20x 4 Gb/s  (10 GB/s), in figure 2 the network speed is shown
over
time.

<div class="P2">

<span id="Image1" class="fr1" style="height:6.86cm;width:13.095cm; padding:0;
">![](https://raw.githubusercontent.com/wiki/Tclv/SBD-2018/Group%2025/Fig2.png)</span>

</div>

<div style="clear:both; line-height:0; width:0; height:0; margin:0; padding:0;">

 

</div>

<span class="T2">Figure 2 – Network speed of a 20 c4.8xlarge cluster
running the RDD with Kryo implementation on the full dataset (data from
Ganglia)</span>

This graph shows that the the cluster ran at nearly the full connection
speed most of the time. As the speed. This implies that the network
speed was not a bottleneck but was nearly completely utilised.

As optimisations for the Spark configuration, the ammount of executors
per node was set to 280 and 3GB/executor. This increased the speed of
processing by about ~6%, while it increased the time to fetch files as
well, thus not increasing the net speed, this can be seen in table 1.

<span class="T2">Table 1 – Run time of normal and optimised
configurations</span>

|           |                  |            |
| :-------- | :--------------- | :--------- |
|           | Listing of files | Processing |
| Normal    | 0.72 min         | 7.1 min    |
| Optimised | 1.2 min          | 6.7 min    |
