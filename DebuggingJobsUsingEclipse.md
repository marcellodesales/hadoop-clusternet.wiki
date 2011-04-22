
# Introduction 

Debugging Hadoop MapReduce jobs may seem very difficult when you are dealing with a large cluster. The suggestion is to use a smaller dataset in a local centralized environment. You can also add counters to the log or print to the standard out in order to verify conditions to the problems.

Hadoop provides a class called "mapred.LocalJobRunner" that can be used to run the MapReduce jobs in a local JVM and, consequently, provide means for remote debugging using Eclipse.

In order to debug a Hadoop job, make sure you have first started the cluster using the command "runtime/bin/start-all.sh" using the local configuration of a single server, as described by the external link "Single Cluster Setup Reference".

## Hadoop Configuration 

The strategy for testing MapReduce jobs locally is to first create unit tests for both the map and reduce classes. However, when you get strange results in the output of your job you may thing about debugging. Using a smaller dataset in the local file-system may reduce your problem scope, and thus, make it easier to find the problem. You can provide the command "hadoop jar" a configuration that sets the local disk as the file-system to use. Here's an example of such configuration, located at "clusternet/conf/hadoop-local.xml":

```
<?xml version="1.0" ?>
<configuration>

        <property>
                <name>fs.default.name</name>
                <value>file:///</value>
        </property>

        <property>
                <name>mapred.job.tracker</name>
                <value>local</value>
        </property>

</configuration>

```

In order to provide this configuration during the Hadoop job submission, you can provide the configuration as a parameter to the job submission as follows:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ /u1/clusternet-working/runtime/bin/hadoop jar dooplogs.jar tfidf.WordsInCorpusTFIDF 
-conf /u1/clusternet-working/conf/hadoop-local.xml /tmp/books /tmp/tfidf-result
```

The execution of the Hadoop job will now use the class "mapred.LocalJobRunner", which will be running the job using the local file-system as specified by the configuration parameter "fs.default.name" along with the job tracker "mapred.job.tracker". The output of the command must be similar to the following:

```
10/12/31 09:32:40 INFO jvm.JvmMetrics: Initializing JVM Metrics with processName=JobTracker, sessionId
10/12/31 09:32:40 INFO input.FileInputFormat: Total input paths to process : 10
10/12/31 09:32:40 INFO mapred.JobClient: Running job: job_local_0001
10/12/31 09:32:40 INFO mapred.MapTask: io.sort.mb = 100
10/12/31 09:32:41 INFO mapred.MapTask: data buffer = 79691776/99614720
10/12/31 09:32:41 INFO mapred.MapTask: record buffer = 262144/327680
10/12/31 09:32:41 INFO mapred.JobClient:  map 0% reduce 0%
10/12/31 09:32:43 INFO mapred.MapTask: Spilling map output: record full = true
10/12/31 09:32:43 INFO mapred.MapTask: bufstart = 0; bufend = 11029372; bufvoid = 99614720
10/12/31 09:32:43 INFO mapred.MapTask: kvstart = 0; kvend = 262144; length = 327680
10/12/31 09:32:44 INFO mapred.MapTask: Finished spill 0
10/12/31 09:32:44 INFO mapred.MapTask: Starting flush of map output
10/12/31 09:32:45 INFO mapred.MapTask: Finished spill 1
10/12/31 09:32:45 INFO mapred.Merger: Merging 2 sorted segments
10/12/31 09:32:45 INFO mapred.Merger: Down to the last merge-pass, with 2 segments left of total size: 20924341 bytes
10/12/31 09:32:46 INFO mapred.Task: Task:attempt_local_0001_m_000000_0 is done. And is in the process of commiting
**10/12/31 09:32:46 INFO mapred.LocalJobRunner:**
10/12/31 09:32:46 INFO mapred.Task: Task 'attempt_local_0001_m_000000_0' done.
10/12/31 09:32:46 INFO mapred.MapTask: io.sort.mb = 100
10/12/31 09:32:46 INFO mapred.JobClient:  map 100% reduce 0%
10/12/31 09:32:46 INFO mapred.MapTask: data buffer = 79691776/99614720
10/12/31 09:32:46 INFO mapred.MapTask: record buffer = 262144/327680
10/12/31 09:32:47 INFO mapred.MapTask: Spilling map output: record full = true
10/12/31 09:32:47 INFO mapred.MapTask: bufstart = 0; bufend = 7757894; bufvoid = 99614720
10/12/31 09:32:47 INFO mapred.MapTask: kvstart = 0; kvend = 262144; length = 327680
10/12/31 09:32:48 INFO mapred.MapTask: Finished spill 0
...
...
```

## HADOOP_OPTS with Debugger Information 

In order to configure the mapred.LocalJobRunner thread to be intercepted by a debugger, you may need to configure the environment variable "HADOOP_OPTS" with the debugging information.

```
export HADOOP_OPTS="-agentlib:jdwp=transport=dt_socket,server=y,suspend=y,address=5000"
```

The environment variable "HADOOP_OPTS" will be captured by any execution from "runtime/bin/hadoop" command, and therefore, **you may only execute it when submitting a Hadoop job.**The option interested for you to debug the job on Eclipse is the "address=5000". Change the port number as your preference. The option "suspend=y" tells the JVM to suspend its execution until a debugger have been attached to the executing job at the given port number.

Running the command in the terminal and verifying its value:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ 
export HADOOP_OPTS="-agentlib:jdwp=transport=dt_socket,server=y,suspend=y,address=5000"

hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ echo $HADOOP_OPTS
-agentlib:jdwp=transport=dt_socket,server=y,suspend=y,address=5000
```

## Starting the Suspended Hadoop MapReduce Job"

After you have configured the HADOOP_OPTS environment variable, you can submit the hadoop job using the regular command. For instance, try running the TF-IDF example as follows:

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ /u1/clusternet-working/runtime/bin/hadoop jar dooplogs.jar tfidf.WordsInCorpusTFIDF 
-conf /u1/clusternet-working/conf/hadoop-local.xml /tmp/books /tmp/tfidf-result
Listening for transport dt_socket at address: 5000
```

## Configuring Eclipse 

In order to debug the job, you must have created a Java Project for your Hadoop MapReduce classes and added all the necessary library. Once you have the source-code without compilation problems, you may add a remote debugger.

Selecting the Java Project of your MapReduce application, go to the Eclipse main menu "Debug -> Debug Configurations -> Remote Java Applications". Change the name of the debugger on top of the screen and add the chosen port number. The screen is similar to the screenshot below:

http://www.ibm.com/developerworks/library/os-ecbug/fig10.jpg

Once you click in the button "Debug", the debugger will be attached to the Hadoop job you have submitted and the execution of the job will continue.

```
hadoop@puppet-master:/u1/clusternet-working/apps/dooplogs$ /u1/clusternet-working/runtime/bin/hadoop jar dooplogs.jar tfidf.WordsInCorpusTFIDF 
-conf /u1/clusternet-working/conf/hadoop-local.xml /tmp/books /tmp/tfidf-result
Listening for transport dt_socket at address: 5000

10/12/31 09:32:40 INFO jvm.JvmMetrics: Initializing JVM Metrics with processName=JobTracker, sessionId
10/12/31 09:32:40 INFO input.FileInputFormat: Total input paths to process : 10
10/12/31 09:32:40 INFO mapred.JobClient: Running job: job_local_0001
10/12/31 09:32:40 INFO mapred.MapTask: io.sort.mb = 100
...
...
```

From this point on, the execution of the job will be suspended in the face of any breakpoint you have added into you classes. The following screenshot shows the breakpoint added to the WordsForDocsReducer class during the execution of the job above on port 5000.

http://hadoop-clusternet.googlecode.com/svn-history/r32/trunk/clusternet/docs/hadoop-clusternet-eclipse-debugger.png