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


# 环境

## 依赖软件
- Pycharm （方便编辑python脚本）
- Docker

## 环境构建
```
cd sql-training/pyflink
docker-compose up -d
```

# 练习

## 流程串通

执行`sql-traning/pyflink/examples/from_kafka_to_kafka.py`，并查看输出是否符合预期。

启动命令
```
cd sql-training
docker-compose exec jobmanager ./bin/flink run -py /opt/examples/from_kafka_to_kafka.py
```
查看输出
```
docker-compose exec kafka kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic TempResults --from-beginning
```
停止job

请访问http://localhost:8081/#/overview ，并选择运行的job，然后点Cancle.

# 常用命令
查看kafka数据






