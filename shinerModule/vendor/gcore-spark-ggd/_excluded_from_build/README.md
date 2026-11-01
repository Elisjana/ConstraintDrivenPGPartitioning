The `application` package (WebServer.scala, UtilsApi.scala, EntResRoutes.scala,
GCoreQueryAPI.scala) is the REST-API layer, unused by our pipeline -- we invoke
`ggd.ERRunner` directly via `java -jar` (see shinerRunner.scala's
runJarWithScriptTimeout). It's excluded here because it fails to compile as
pulled from upstream (github.com/smartdatalake/gcore-spark-ggd):
UtilsApi.scala imports ggd.discovery.clustering.DistanceMap, a package that
does not exist anywhere in the pushed repo, and WebServer.scala imports its
own visCommands val which is commented out in the same file. Confirmed via
grep that nothing under ggd/, algebra/, spark/, compiler/, parser/, schema/
imports anything from `application`, so excluding it does not affect the
ERRunner entry point or anything it transitively calls.
