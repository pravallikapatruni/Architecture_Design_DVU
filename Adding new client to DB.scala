// Databricks notebook source
import java.sql.DriverManager

val jdbcUsername = "dvuadmin"
val jdbcPassword=dbutils.secrets.get(scope = "rocket-secret-scope", key = "Rocket-sql-jdbc")
val jdbcHostname = "dvusqlserver2.database.windows.net" //typically, this is in the form or servername.database.windows.net
val jdbcPort = 1433
val jdbcDatabase ="DVUDB"

import java.util.Properties

val jdbc_url = s"jdbc:sqlserver://${jdbcHostname}:${jdbcPort};database=${jdbcDatabase};encrypt=true;trustServerCertificate=false;hostNameInCertificate=*.database.windows.net;loginTimeout=60;"
val connectionProperties = new Properties()

// COMMAND ----------

// val clientid=4
// val clientName="test"
// val insertcommand= "SET IDENTITY_INSERT Clients ON"
// //INSERT into Clients (clientID,clientName) values (4,'test'))"
// print(insertcommand)
// val command = "(SELECT * FROM DataContributors where clientid="+clientid+") AS t"
// val df = sqlContext.read.format("jdbc").options(
//   Map(
//     "url" -> jdbc_url,
//     "user" -> jdbcUsername,
//     "password" -> jdbcPassword,
//     "query" -> insertcommand)).load()
// df.show()

// COMMAND ----------

// val data = Seq((4, "test")).toDF("clientID","clientName")

// COMMAND ----------

// data.write
//   .format("jdbc")
//   .option("url", jdbc_url)
//   .option("dbtable", "Clients")
//   .option("user", jdbcUsername)
//   .option("password", jdbcPassword)
//   .mode("append")
//   .save()

// COMMAND ----------

// import java.sql.DriverManager

// var sql = "set IDENTITY_INSERT Clients ON INSERT into Clients (clientID,clientName) values ((select max(clientID)+1 from Clients),'test1')"
// sql = """update [SubTasks] set jsonconfig = '{
//     "filePath": "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ucare/temp/postpay-member-weekly/member20221101/memsegments/MEMB.txt", 
//     "fileType": "csv", 
//     "mappingPath": "/dbfs/mnt/dvu/Configs/ucare/layout/member/MEMB-Layout-Mapping.csv", 
//     "name": "Member", 
//     "typeParameters": {
//         "header":"false",
//         "delimiter":"|",
//     }
// }' where subtaskid=144"""

// sql = "select max(subtaskid) from subtasks"
// sql=
// """
// update [SubTasks] set jsonconfig = '{"parameterList": {"moduleName": "MEM", "endDate": "2022-08-31", "generateReport": "false", "rawFileID": "15", "numPartitions": "8", "dataLocation": "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ucare/temp/postpay-member-weekly/QCTest/BHDR.csv", "beginDate": "2019-09-01", "shouldRun": "false", "shouldCache": "true", "dataContributorName": "UCARE", "writeRunStatus": "false", "shouldWrite": "false", "tagID": "149", "mapLocation": "/dbfs/mnt/dvu/Data/Maps", "clientName": "POC", "numCores": "32", "tempFolder": "/dbfs/mnt/dvu/temp", "reportLocation": "/dbfs/mnt/dvu/Working/Reports/POC/UCARE/", "metaLocation": "/dbfs/mnt/dvu/Data/Meta/", "writeJsonValidation": "false"}, "delimiter": "|", "jsonName": "", "runConfig": "local", "fileName": ""}'
// where subtaskid=146 """
// //sql = "update subtasks set subTaskOrder=0 where subtaskid<147 and subtaskid>143"
// sql = "select subTaskID, jsonconfig from [Subtasks] where subtaskid >143 and subtaskid<148"

// val connection = DriverManager.getConnection(jdbc_url, jdbcUsername, jdbcPassword)
// val statement = connection.createStatement()
// val resultSet=statement.executeQuery(sql)
// while(resultSet.next()){
//   println(resultSet.getString(1))
//   println(resultSet.getString(2))
// }

///dbfs/mnt/dvu/Configs/ucare/layout/member/BHDR-Layout-Mapping.csv
//print(result.getString(0))

// COMMAND ----------

// MAGIC %md
// MAGIC DataReader Subtask Insert

// COMMAND ----------

import java.sql.DriverManager

var sql = "set IDENTITY_INSERT subtasks ON INSERT into Clients (clientID,clientName) values ((select max(clientID)+1 from Clients),'test1')"

var sqlinsertdatareader ="set IDENTITY_INSERT subtasks ON INSERT into subTasks (subTaskID,taskID,subTaskName,subTaskTypeID,jsonConfig,parentSubTaskID,subTaskStatus,subTaskOrder,subTaskStartTime,subTaskEndTime) values ((select max(subTaskID)+1 from subtasks),55,'Data Reader',5,'{}',1,3,1,'','')"

val connection = DriverManager.getConnection(jdbc_url, jdbcUsername, jdbcPassword)
val statement = connection.createStatement()
val resultSet=statement.executeQuery(sqlinsertdatareader)
statement.close()
connection.close()

// while(resultSet.next()){
//   println(resultSet.getString(1))
//   println(resultSet.getString(2))
// }

///dbfs/mnt/dvu/Configs/ucare/layout/member/BHDR-Layout-Mapping.csv
//print(result.getString(0))

// COMMAND ----------

var sqlUpdateDataReader = """update [SubTasks] set jsonconfig = '{
    "filePath": "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ucare/temp/postpay-pharmacy-weekly/rx20221101/phmsegments/RXPI.txt", 
    "fileType": "csv", 
    "mappingPath": "/dbfs/mnt/dvu/Configs/ucare/layout/pharmacy/RXPI-Layout-Mapping.csv", 
    "name": "Pharmacy", 
    "typeParameters": {
        "header":"false",
        "delimiter":"|",
    }
}' where subtaskid=218 """

val connection = DriverManager.getConnection(jdbc_url, jdbcUsername, jdbcPassword)
val statement = connection.createStatement()
val resultSet=statement.executeQuery(sqlUpdateDataReader)
statement.close()
connection.close()


// COMMAND ----------

// MAGIC %md
// MAGIC Transformation Subtask Insert

// COMMAND ----------

import java.sql.DriverManager

var sql = "set IDENTITY_INSERT subtasks ON INSERT into Clients (clientID,clientName) values ((select max(clientID)+1 from Clients),'test1')"

var sqlinsertTransformation = "set IDENTITY_INSERT subtasks ON INSERT into subTasks(subTaskID,taskID,subTaskName,subTaskTypeID,jsonConfig,parentSubTaskID,subTaskStatus,subTaskOrder,subTaskStartTime,subTaskEndTime) values((select max(subTaskID)+1 from subtasks),55,'Transformation',8,'{}',239,3,1,'','')"


//sql = "select subTaskID, jsonconfig from [Subtasks] where subtaskid >143 and subtaskid<148"

val connection = DriverManager.getConnection(jdbc_url, jdbcUsername, jdbcPassword)

val statement = connection.createStatement()
val resultSet = statement.executeQuery(sqlinsertTransformation)
statement.close()
connection.close()

// val statement1 = connection.createStatement()
// val resultSet1=statement1.executeQuery(sqlUpdateTransformation)

// while(resultSet.next()){
//   println(resultSet.getString(1))
//   println(resultSet.getString(2))
// }
///dbfs/mnt/dvu/Configs/ucare/layout/member/BHDR-Layout-Mapping.csv
//print(result.getString(0))

// COMMAND ----------

var sqlUpdateTransformation = """update [SubTasks] set jsonconfig = '{
  "dataObjects": [
    {
      "alias": "DateFormat",
      "functionName": "dateFormat",
      "functionParameters": {
        "columnName": "payerLinePaidDate",
        "originalDateFormat": "yyyyMMdd",
        "targetDateFormat": "yyyy-MM-dd"
      }
    },
	{
      "alias": "DateFormat",
      "functionName": "dateFormat",
      "functionParameters": {
        "columnName": "payerAdjudicatedLineUnitsOfServiceQuantity",
        "originalDateFormat": "yyyyMMdd",
        "targetDateFormat": "yyyy-MM-dd"
      }
    },
	{
      "alias": "DateFormat",
      "functionName": "dateFormat",
      "functionParameters": {
        "columnName": "lineServiceFromDate",
        "originalDateFormat": "yyyyMMdd",
        "targetDateFormat": "yyyy-MM-dd"
      }
    },
	{
      "alias": "DateFormat",
      "functionName": "dateFormat",
      "functionParameters": {
        "columnName": "lineServiceToDate",
        "originalDateFormat": "yyyyMMdd",
        "targetDateFormat": "yyyy-MM-dd"
      }
    }
  ]
}' where subtaskid=213 """

val connection = DriverManager.getConnection(jdbc_url, jdbcUsername, jdbcPassword)
val statement = connection.createStatement()
//val resultSet=
statement.executeQuery(sqlUpdateTransformation)
statement.close()
connection.close()

// COMMAND ----------

var sql = "set IDENTITY_INSERT subtasks ON INSERT into Clients (clientID,clientName) values ((select max(clientID)+1 from Clients),'test1')"

var sqlinsertRunrules ="set IDENTITY_INSERT subtasks ON INSERT into subTasks (subTaskID,taskID,subTaskName,subTaskTypeID,jsonConfig,parentSubTaskID,subTaskStatus,subTaskOrder,subTaskStartTime,subTaskEndTime) values ((select max(subTaskID)+1 from subtasks),55,'Run Rules',2,'{}',240,3,1,'','')"

val connection = DriverManager.getConnection(jdbc_url, jdbcUsername, jdbcPassword)
val statement = connection.createStatement()
val resultSet= statement.executeQuery(sqlinsertRunrules)
statement.close()
connection.close()
// while(resultSet.next()){
//   println(resultSet.getString(1))
//   println(resultSet.getString(2))
// }
///dbfs/mnt/dvu/Configs/ucare/layout/member/BHDR-Layout-Mapping.csv
//print(result.getString(0))

// COMMAND ----------

var sqlUpdateRunrules = 
"""
update [SubTasks] set jsonconfig = '{"parameterList": {"moduleName": "MEM", "endDate": "2022-08-31", "generateReport": "false", "rawFileID": "15", "numPartitions": "8", "dataLocationMem": "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ucare/temp/postpay-member-weekly/member20221101", "dataLocationMed": "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ucare/temp/postpay-claim-weekly/claim20221101", "dataLocationPhm": "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ucare/temp/postpay-pharmacy-weekly/rx20221101", "dataLocationPrv": "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ucare/temp/postpay-provider-weekly/provider20221101", "mappingLocation": "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/Data/ucare/layout" "beginDate": "2019-09-01", "shouldRun": "false", "shouldCache": "true", "dataContributorName": "UCARE", "writeRunStatus": "false", "shouldWrite": "false", "tagID": "143", "mapLocation": "/dbfs/mnt/dvu/Data/Maps", "clientName": "POC", "numCores": "32", "tempFolder": "/dbfs/mnt/dvu/temp", "reportLocation": "/dbfs/mnt/dvu/Working/Reports/POC/UCARE/", "metaLocation": "/dbfs/mnt/dvu/Data/Meta/", "writeJsonValidation": "false"}, "delimiter": "|", "jsonName": "", "runConfig": "local", "fileName": ""}'
where subtaskid=146  """

val connection = DriverManager.getConnection(jdbc_url, jdbcUsername, jdbcPassword)
val statement = connection.createStatement()
val resultSet=statement.executeQuery(sqlUpdateRunrules)
statement.close()
connection.close()

// COMMAND ----------

// /dbfs/mnt/dvu/Data/ucare/temp

// COMMAND ----------


