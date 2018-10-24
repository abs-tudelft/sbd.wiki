# Group 12

## AWS

Bigger is not always better. For this specific data analysis the AWS network bandwidth is the biggest bottleneck so optimizing this is the most important. That means that using bigger instances is not always better, we noticed that smaller instances offered more network bandwidth per dollar. But did get compute constrained for sufficiently small instances, we were able to fix this by implementing a custom more efficient csv parser that only reads the values needed by this analysis reducing the amount of memory and compute that was needed in the initial load stage. This allowed us to run on smaller instances meaning that we could run the analysis for a lower cost.

## Spark

Less is more. To improve performance it was imperative that the amount of data that needs to be processed is as small as possible. This is something we already did for the initial data load, but after that it is just as important to reduce the amount of data after each processing stage, this reduces the amount of data shuffled that is the input of the next stage. For example, it's better to use a simple object with 2 keys then a tuple because the data representation is smaller in memory. This also means that operations that do a pure count instead of a reduce are more efficient. This is what we saw when we compared map(key => (key, 1).reduceByKey(_ + _) versus groupBy(key => key).count(). 

### Filtering for the top 10!

Preliminary filtering helps because initially we aggregated a per day array of (Name, Count) objects. When we replaced this simple aggregation by one that filtered the top 10 of a day during aggregation our speed greatly increased. The amount of data left after aggregating was 100 times smaller, this improved the speed as the following stages got a significant speedup.

### Coalesce is bad

Besides these performance optimization's it also never hurts to check if Spark inferred stages that were in line with what you expect. We for example had the unlucky situation where spark combined our last processing step with the final coalesce(1) into 1 stage, this meant the whole last stage only ran on 1 node instead of the whole cluster, inserting an repartition(200) separated the 2 parts into 2 separate stages allowing the last processing step to run on the whole cluster this increased our total performance by 40%.