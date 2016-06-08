# GraphXtlibs: extlibs for GraphX

GraphX comes with only a handful of graph algorithms; PageRank, TriangleCount, and ConnectedComponents and a couple more. Others of course have come up with extensions (there are a few in GraphX packages, e.g.). 

GraphXtlibs is a collection of 'non-trivial' algorithms for GraphX. Here are algorithms, with a brief description. I will probably keep adding to these. For more details pls see a talk I gave a couple of years back at ACM SF Bay, with link to the slides http://www.meetup.com/SF-Bay-ACM/events/124882062/

### Enumerating Triangles
Finding (and counting) all triangles in a graph is straightforward: (1) Collect all the neighbors of each node, (2) Create a candidate edge between each pair of its neighbors and (3) Check to see if a candidate edge is an actual edge to declate a triangle. TriangleCount in GraphX does it slightly differently: for each edge, it collects all neighbors of the nodes at each end of the edge and then checks to see if an edge in the original graph exists between any node from one end to another node on the other end.

Problem with both these methods is that a node V with degree K will create K^2 intermediate records. Think of a star graph with N+1 nodes, for example, N^2 records will have to be created either way.

There is a clever way to avoid running into high-degree nodes that is implemented in TriangleCount2 

Cohen, Jonathan. "Graph twiddling in a MapReduce world." Computing in Science & Engineering 11.4 (2009): 29-41.

```scala
val rawEdges = sc.parallelize(Array( 0L->1L, 0L->2L, 3L->1L, 3L->2L, 3L->4L, 1L->2L), 2)
val graph = Graph.fromEdgeTuples(rawEdges, true).cache()
val triangleCount = TriangleCount2.run(graph).count  
```  

### Enumerating Rectangle
Enumerating rectangles is slightly trickier as you need to consider 3 equivalency classes instead of just one (see above). An efficient algorithm based on the same paper is implemented in RectangleCount2

```scala
val rawEdges = sc.parallelize(Array( 0L->1L, 0L->2L, 3L->1L, 3L->2L, 3L->4L, 1L->2L), 2)
val graph = Graph.fromEdgeTuples(rawEdges, true).cache()
val rectangleCount = RectangleCount2.run(graph).count
```

### All-node Personal PageRank
Personal PageRank can be approximated by initiating many random walks from each node in the graph and averaging over the number of times a walk initiating from a node visits another node. To perform K walks of length L, you will generally need K*L rounds of map-reduce, each generating N records for a graph of N nodes. A simple trick implemented in paper below "stiches" together sqrt(L) random walks each of length sqrt(L) to simulate L random walks of length L, effectively cutting down the cost from L^2 to L. 
Bahmani Bahman, Kaushik Chakrabarti, and Dong Xin. "Fast personalized pagerank on mapreduce." Proceedings of the 37th SIGMOD international conference on Management of data. 2011
```scala
val shortWalkLength = 2
val numSeeds = 2
val rawEdges = sc.parallelize(Array( 0L->0L), 2)
val graph = Graph.fromEdgeTuples(rawEdges, true).cache()
val page = LocalPageRank.run(graph,shortWalkLength,numSeeds,stich=true)
```

### Minimum-Spanning-Tree
This is the simplest application of a more general trick to partition the graph into smaller subsets, perform a local computation and merge. MinSpanningTree implements this using mapPartitions. 

Lattanzi, Silvio, et al. "Filtering: a method for solving graph problems in mapreduce.” 2011

```scala
val graph = GraphGenerators.starGraph(sc,10).mapEdges(_ => 1.0)     
val numNodes = graph.vertices.count 
val densityFactor=1.2
val tree = MinSpanningTree.run(graph,(numNodes*densityFactor).toLong,numNodes)
```