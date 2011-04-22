
# Introduction 

Hive comes configured to use Derby as the metastore. Based on the default hive configuration, different directories called metastore_db can be created in different locations... If you are prototyping and trying hive with your peers, it is even worse... Someone creates a table, others don't see it due to the fact that users are not using the same metastore_db file... Very annoying side-effect... 

 == Setting Up MySQL as Hive Metastore 

 # Install MySQL Admin/Client
 # Create the hadoop user and grant permissions to the user:

```
mysql -u root -p

CREATE USER 'hadoop'@'localhost' IDENTIFIED BY 'hadoop';
GRANT ALL PRIVILEGES ON *.* TO 'hadoop'@'localhost' WITH GRANT OPTION;
```

## Modify hive-site.xml 

To change the metastore configuration, you can specify the metastore_db path javax.jdo.option.ConnectionURL... More information at http://wiki.apache.org/hadoop/Hive/AdminManual/MetastoreAdmin.

I preferred to use MySQL as the metastore because it allows different users to use the CLI interface using the hadoop user through the config... More information at http://blog.milford.io/2010/06/installing-apache-hive-with-a-mysql-metastore-in-centos/

The hive-site.xml is located at the directory "clusternet/conf" as it is version-controlled.

```
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>

<configuration>
  <property>
    <name>javax.jdo.option.ConnectionURL</name>
    <value>jdbc:mysql://localhost:3306/hive?createDatabaseIfNotExist=true</value>
  </property>
  <property>
    <name>javax.jdo.option.ConnectionDriverName</name>
    <value>com.mysql.jdbc.Driver</value>
  </property>
  <property>
    <name>javax.jdo.option.ConnectionUserName</name>
    <value>hadoop</value>
  </property>
  <property>
    <name>javax.jdo.option.ConnectionPassword</name>
    <value>hadoop</value>
  </property>
</configuration>
```

Now you can login with any Linux user instead of Hadoop. Also, different users will use the same MySQL "hadoop" user through the CLI:

```
[mdesales@cu093 sql]$ hive
Hive history file=/tmp/mdesales/hive_job_log_mdesales_201011201626_1046076545.txt
hive> 
```

## Troubleshooting 

If you get the Access denied error it means that the grant failed... take a look at the hive logs...

```
[mdesales@cu093 clusternet]$ hive
Hive history file=/tmp/mdesales/hive_job_log_mdesales_201011092051_775400090.txt
hive> show tables;
FAILED: Error in metadata: javax.jdo.JDOFatalDataStoreException: Access denied for user 'hadoop'@'localhost' to database 'hive'
NestedThrowables:
com.mysql.jdbc.exceptions.MySQLSyntaxErrorException: Access denied for user 'hadoop'@'localhost' to database 'hive'
FAILED: Execution Error, return code 1 from org.apache.hadoop.hive.ql.exec.DDLTask
hive> exit
```

So I could fix it by using the syntax username @ host:

```
GRANT ALL PRIVILEGES ON *.* TO 'hadoop'@'localhost' WITH GRANT OPTION;
```