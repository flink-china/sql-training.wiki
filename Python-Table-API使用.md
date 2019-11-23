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

# 常用命令
查看kafka数据






