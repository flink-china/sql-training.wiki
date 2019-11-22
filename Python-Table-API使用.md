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

## 获取 Docker Compose 配置

Docker Compose 环境通过一个 YAML 文件来配置。默认的文件路径是 `docker-compose.yml`。

通过 clone 我们的 Git 仓库可以获取该培训环境的配置文件。

```
git clone https://github.com/flink-china/sql-training.git
```

## 环境构建
```
cd sql-training/pyflink
docker-compose up -d
```
注意：window用户需要修改docker-compose.yml中的volumes路径，例如，修改为：
```
volumns:
  - C:\Users\xxx\Downloads\sql-traning-master\pyflink\examples:opt/examples
```

## 环境验证

执行`sql-traning/pyflink/examples/from_kafka_to_kafka.py`，并查看输出是否符合预期。

启动命令
```
cd sql-training/pyflink
docker-compose exec jobmanager ./bin/flink run -py /opt/examples/from_kafka_to_kafka.py
```
查看输出
```
docker-compose exec kafka kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic TempResults --from-beginning
```
停止job

请访问http://localhost:8081/#/overview ，并选择运行的job，然后点Cancle.



# 练习


# 常用命令
查看kafka数据






