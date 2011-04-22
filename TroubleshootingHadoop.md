
# Introduction 

You may sometimes face problems while trying to run a hadoop job. Here are a few collected examples of problems and their solutions. Most of the errors are found in the "logs" directory inside of "runtime", that is, the actual hadoop logs. Those are indicated while starting hadoop.

### ERROR org.apache.hadoop.hdfs.server.namenode.NameNode: org.apache.hadoop.hdfs.server.common.InconsistentFSStateException: Directory /tmp/hadoop/datastore/dfs/name is in an inconsistent state: storage directory does not exist or is not accessible. 

Found in the namenode logs, this error is related to the temporary hadoop file-system getting inconsistent. If you don't have any data stored in it, you may re-format the file-system using the following command:

```
hadoop@puppet-master:/u1/clusternet/apps/dooplogs$ /u1/clusternet-working/runtime/bin/hadoop namenode -format
```

The output to the command must be similar to the following:

```
10/12/31 08:20:02 INFO namenode.NameNode: STARTUP_MSG: 
/************************************************************
STARTUP_MSG: Starting NameNode
STARTUP_MSG:   host = puppet-master.clusternet/192.168.48.4
STARTUP_MSG:   args = [-format]
STARTUP_MSG:   version = 0.20.2+737
STARTUP_MSG:   build = git://bruno-desktop/ on branch  -r 98c55c28258aa6f42250569bd7fa431ac657bdbd; compiled by 'bruno' on Mon Oct 11 09:37:19 PDT 2010
************************************************************/
10/12/31 08:20:03 INFO namenode.FSNamesystem: fsOwner=hadoop
10/12/31 08:20:03 INFO namenode.FSNamesystem: supergroup=supergroup
10/12/31 08:20:03 INFO namenode.FSNamesystem: isPermissionEnabled=true
10/12/31 08:20:03 INFO namenode.FSNamesystem: isAccessTokenEnabled=false accessKeyUpdateInterval=0 min(s), accessTokenLifetime=0 min(s)
10/12/31 08:20:04 INFO common.Storage: Image file of size 112 saved in 0 seconds.
10/12/31 08:20:04 INFO common.Storage: Storage directory /tmp/hadoop/datastore/dfs/name has been successfully formatted.
10/12/31 08:20:04 INFO namenode.NameNode: SHUTDOWN_MSG: 
/************************************************************
SHUTDOWN_MSG: Shutting down NameNode at puppet-master.clusternet/192.168.48.4
************************************************************/
```

Now you can restart all hadoop apps:

```
hadoop@puppet-master:/u1/clusternet/apps/dooplogs$ /u1/clusternet-working/runtime/bin/stop-all.sh 
stopping jobtracker
puppet-master: no tasktracker to stop
stopping namenode
puppet-master: stopping datanode
puppet-master: stopping secondarynamenode

hadoop@puppet-master:/u1/clusternet/apps/dooplogs$ /u1/clusternet-working/runtime/bin/start-all.sh 
starting namenode, logging to /u1/clusternet/runtime/bin/../logs/hadoop-hadoop-namenode-puppet-master.clusternet.out
puppet-master: starting datanode, logging to /u1/clusternet/runtime/bin/../logs/hadoop-hadoop-datanode-puppet-master.clusternet.out
puppet-master: starting secondarynamenode, logging to /u1/clusternet/runtime/bin/../logs/hadoop-hadoop-secondarynamenode-puppet-master.clusternet.out
starting jobtracker, logging to /u1/clusternet/runtime/bin/../logs/hadoop-hadoop-jobtracker-puppet-master.clusternet.out
puppet-master: starting tasktracker, logging to /u1/clusternet/runtime/bin/../logs/hadoop-hadoop-tasktracker-puppet-master.clusternet.out
```