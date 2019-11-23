在本章节 您将了解以下内容

* Python Table API相关的概念及实现架构
* 核心算子及使用
* Python UDF编写
* Job提交及运行
* Python Shell使用

# Slides

* [Python Table API traning]()

# 文档

下面的文档可能会为您的培训提供帮助：

* [Build PyFlink](https://ci.apache.org/projects/flink/flink-docs-master/flinkDev/building.html) - 如何生成PyFlink安装包，并安装到本机


# 练习

## 1-流程串通，从kafka读并写到kafka

启动命令
```
cd sql-training/pyflink
docker-compose exec -d jobmanager ./bin/flink run -py /opt/examples/from_kafka_to_kafka.py
```
查看输出
```
docker-compose exec kafka kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic TempResults --from-beginning
```
停止job

请访问http://localhost:8081/#/overview ，并选择运行的job，然后点Cancle.

## 2-找到一个特定的 Ride

修改`pyflink/examples/find_ride_id.py`，找出 ride `123` 的上下车事件记录。(主体程序已写好，只需要替换脚本里的`???`即可)

输出的内容大致如下：

```
{"rideId":123,"taxiId":2013000123,"isStart":true,"lon":-73.98036,"lat":40.730495,"psgCnt":6,"rideTime":"2013-01-01T00:01:00Z"}
{"rideId":123,"taxiId":2013000123,"isStart":false,"lon":-73.98785,"lat":40.740902,"psgCnt":6,"rideTime":"2013-01-01T00:07:00Z"}
```

<details>
<summary>点击查看答案</summary>

----
```python
    st_env\
        .from_path("source")\
        .where("rideId=123")\
        .insert_into("sink")
```

该查询使用 ride id 过滤数据。

----
</details>

## 3-将Upsert表写入Elasticsearch

修改pyflink/examples/area_cnts.py文件，查询离开每个地区的行程数并将结果写入`Sink_AreaCnts`表。

`Sink_AreaCnts`是一张upsert表，对应Elasticsearch中的一个索引。 由于是upsert表，`Sink_AreaCnts`可以接收新数据或者根据key更新原有的数据。

查询结果的schema必须与目标表的schema一致。以下是`Sink_AreaCnts`表的schema。

```
Flink SQL> DESCRIBE Sink_AreaCnts;
root
 |-- areaId: INT
 |-- cnt: BIGINT
```

您可以通过[http://localhost:9200](http://localhost:9200)访问Elasticsearch的REST API。 以下链接可用于查看`Sink_AreaCnts`表所对应的索引`area-cnts`。

**注意：** Elasticsearch会在第一条数据写入`Sink_AreaCnts`时自动创建`area-cnts`索引，所以在初始状态下并没有索引数据。

* 列出所有索引： [http://localhost:9200/_cat/indices?v](http://localhost:9200/_cat/indices?v)
* 查看`area-cnts`索引: [http://localhost:9200/area-cnts](http://localhost:9200/area-cnts)
* 查看`area-cnts`索引的统计信息: [http://localhost:9200/area-cnts/_stats](http://localhost:9200/area-cnts/_stats)
* 查看`area-cnts`索引的内容: [http://localhost:9200/area-cnts/_search](http://localhost:9200/area-cnts/_search)

在任务执行过程中，您可以通过刷新页面[http://localhost:9200/area-cnts/_stats](http://localhost:9200/area-cnts/_stats)看到document的计数器（`_all.primaries.docs.count`和`_all.primaries.docs.deleted`）在不断增长。

```
{
  "_shards": {
    "total": 10,
    "successful": 5,
    "failed": 0
  },
  "_all": {
    "primaries": {
      "docs": {
        "count": 15233,
        "deleted": 78447
      },
      "store": {
        "size_in_bytes": 3576466
      },
      ...
```

**注意：** 目前`INSERT INTO`语句无法通过SQL CLI停止。请通过Flink Web UI（[http://localhost:8081](http://localhost:8081)）查看并停止任务。

<details>
<summary>点击查看答案</summary>

----
```python
    # register udf
    st_env.register_java_function("toAreaId", "com.ververica.sql_training.udfs.ToAreaId")

    # query
    st_env.from_path("source")\
        .add_columns("toAreaId(lon, lat) as areaId")\
        .group_by("areaId")\
        .select("areaId, count(1)")\
        .insert_into("sink")
```

----
</details>

## 计算每个出租车的统计信息

计算每一辆出租车的司机替换数和服务乘客数。

<details>
<summary>点击查看提示</summary>

----
* 用两个子查询分别来司机的替换数和服务乘客数，最红通过 `taxId` 属性来关联获得结果。
----
</details>

<br>
输出数据类似如下信息:

```
   taxiId                  shiftCnt                    psgCnt
2013009497                         1                        26
2013009261                         1                         8
2013003937                         2                        27
2013008238                         1                        30
2013006197                         1                        12
2013001680                         1                        29
2013005414                         2                        10
2013004937                         1                        16
```

<details>
<summary>点击查看答案</summary>

----
```sql
SELECT s.taxiId, s.shiftCnt, p.psgCnt
FROM 
    (SELECT taxiId, COUNT(*) AS shiftCnt
     FROM DriverChanges
     GROUP BY taxiId) s 
  JOIN
    (SELECT taxiId, SUM(psgCnt) AS psgCnt
     FROM Rides
     WHERE isStart
     GROUP BY taxiId) p
  ON s.taxiId = p.taxiId;
```

第一个子查询计算每个出租车的司机替换数；第二个子查询统计每一辆出租车的乘客数。最后，外部的关联查询连接两个子查询的结果。

由于两个子查询都不断产生结果，但是会受限于 `taxId` 值的总数。因此，我们可以JOIN两个子查询的结果，而不会导致state占用太大空间的问题。

----
</details>

# 常用命令
查看kafka数据






