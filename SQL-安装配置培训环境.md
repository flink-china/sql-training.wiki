本 Apache Flink SQL 培训基于 Flink SQL CLI 客户端，一个交互式的客户端用于提交 SQL 查询到 Flink 并可视化计算结果。本培训假设您已经有基础的 SQL 知识。你将不需要编写 Java 或 Scala 代码或使用 IDE。

本培训环境使用 Docker Compose 来安装配置。该 Docker Compose 包含了多个 Docker 容器运行了不同的服务：

* 一个 Flink SQL 客户端容器用于提交查询和可视化结果，
* 一个 Flink master 和一个 Flink worker 容器，用于运行查询，
* 一个 Apache Kafka 容器，用于生成输入流和消费输出流，
* 一个 Apache Zookeeper 容器（Kafka 的依赖），
* 一个 ElasticSearch 容器，用于维护一个外部物化表，
* 一个 Hive 容器，用于部署Hive环境以及对接Hive的Flink SQL客户端。

所有的容器均可从 Docker Hub 上公开可用的镜像获取。

# 要求

* **你只需要在你的电脑上安装[Docker](https://www.docker.com)。**

Docker 适用于 Linux, MacOS, 和 Windows。

**注意**：你需要为配置 Docker 配置足够的资源，以避免培训环境卡死无响应。
我们在以 3-4 GB 内存和 3-4 CPU 核运行的 Docker 上拥有良好的体验。

# 获取 Docker Compose 配置

Docker Compose 环境通过一个 YAML 文件来配置。默认的文件路径是 `docker-compose.yml`。

通过 clone 我们的 Git 仓库可以获取该培训环境的配置文件。

```
git clone https://github.com/flink-china/sql-training.git
```

或者直接下载该[配置文件](https://raw.githubusercontent.com/flink-china/sql-training/master/docker-compose.yml)到本地目录。

# 启动培训环境

为了运行培训环境，Docker 引擎需要先运行在你的电脑上。

另外，所有必需的 Docker 镜像都必须存在于本地映像存储中。Docker 会自动检查缺少的镜像并从 [Docker Hub](http://hub.docker.com) 下载。当第一次运行这个命令的时候，大概会花费几分钟去下载所有依赖的镜像（大约 2.3GB）。一旦镜像可用了，培训环境一般能在几秒钟内启动。

<!--
----
**Note:** If you attend an on-site training, we distribute USB drives that contain all Docker images to avoid stressing the conference WiFi. Once you plugged the USB drive in, run the following command to load all Docker images into your local image store.

```
docker load -i <PATH-TO-USB-DRIVE>/sql-training/docker-images.tar
```
----
-->

为了启动培训环境，需要打开命令行（Windows 用户可以使用 `cmd`），进入包含`docker-compose.yml`文件的目录，然后运行如下命令。 

* **Linux & MacOS**

```bash
docker-compose up -d
```

* **Windows**

```
set COMPOSE_CONVERT_WINDOWS_PATHS=1
docker-compose up -d
```

----

这个 `docker-compose` 会以 detached 模式启动所有 Docker Compose 配置中定义的容器。你可以通过访问 Flink Web UI [http://localhost:8081](http://localhost:8081) 来检查环境是否正确运行了。

# 进入 SQL CLI 客户端


运行如下命令进入 SQL CLI 客户端：


```bash
docker-compose exec sql-client ./sql-client.sh
```

该命令会在容器中启动 SQL CLI 客户端。你应该能在 CLI 客户端中看到如下的环境界面。

```

                                   ▒▓██▓██▒
                               ▓████▒▒█▓▒▓███▓▒
                            ▓███▓░░        ▒▒▒▓██▒  ▒
                          ░██▒   ▒▒▓▓█▓▓▒░      ▒████
                          ██▒         ░▒▓███▒    ▒█▒█▒
                            ░▓█            ███   ▓░▒██
                              ▓█       ▒▒▒▒▒▓██▓░▒░▓▓█
                            █░ █   ▒▒░       ███▓▓█ ▒█▒▒▒
                            ████░   ▒▓█▓      ██▒▒▒ ▓███▒
                         ░▒█▓▓██       ▓█▒    ▓█▒▓██▓ ░█░
                   ▓░▒▓████▒ ██         ▒█    █▓░▒█▒░▒█▒
                  ███▓░██▓  ▓█           █   █▓ ▒▓█▓▓█▒
                ░██▓  ░█░            █  █▒ ▒█████▓▒ ██▓░▒
               ███░ ░ █░          ▓ ░█ █████▒░░    ░█░▓  ▓░
              ██▓█ ▒▒▓▒          ▓███████▓░       ▒█▒ ▒▓ ▓██▓
           ▒██▓ ▓█ █▓█       ░▒█████▓▓▒░         ██▒▒  █ ▒  ▓█▒
           ▓█▓  ▓█ ██▓ ░▓▓▓▓▓▓▓▒              ▒██▓           ░█▒
           ▓█    █ ▓███▓▒░              ░▓▓▓███▓          ░▒░ ▓█
           ██▓    ██▒    ░▒▓▓███▓▓▓▓▓██████▓▒            ▓███  █
          ▓███▒ ███   ░▓▓▒░░   ░▓████▓░                  ░▒▓▒  █▓
          █▓▒▒▓▓██  ░▒▒░░░▒▒▒▒▓██▓░                            █▓
          ██ ▓░▒█   ▓▓▓▓▒░░  ▒█▓       ▒▓▓██▓    ▓▒          ▒▒▓
          ▓█▓ ▓▒█  █▓░  ░▒▓▓██▒            ░▓█▒   ▒▒▒░▒▒▓█████▒
           ██░ ▓█▒█▒  ▒▓▓▒  ▓█                █░      ░░░░   ░█▒
           ▓█   ▒█▓   ░     █░                ▒█              █▓
            █▓   ██         █░                 ▓▓        ▒█▓▓▓▒█░
             █▓ ░▓██░       ▓▒                  ▓█▓▒░░░▒▓█░    ▒█
              ██   ▓█▓░      ▒                    ░▒█▒██▒      ▓▓
               ▓█▒   ▒█▓▒░                         ▒▒ █▒█▓▒▒░░▒██
                ░██▒    ▒▓▓▒                     ▓██▓▒█▒ ░▓▓▓▓▒█▓
                  ░▓██▒                          ▓░  ▒█▓█  ░░▒▒▒
                      ▒▓▓▓▓▓▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒▒░░▓▓  ▓░▒█░
          
    ______ _ _       _       _____  ____  _         _____ _ _            _  BETA   
   |  ____| (_)     | |     / ____|/ __ \| |       / ____| (_)          | |  
   | |__  | |_ _ __ | | __ | (___ | |  | | |      | |    | |_  ___ _ __ | |_ 
   |  __| | | | '_ \| |/ /  \___ \| |  | | |      | |    | | |/ _ \ '_ \| __|
   | |    | | | | | |   <   ____) | |__| | |____  | |____| | |  __/ | | | |_ 
   |_|    |_|_|_| |_|_|\_\ |_____/ \___\_\______|  \_____|_|_|\___|_| |_|\__|
          
        Welcome! Enter HELP to list all available commands. QUIT to exit.
```

# 运行一个简单的查询

执行一个简单的查询：

```bash
SELECT * FROM Rides;
```

CLI 客户端会进入结果可视化模式，并展示结果。

```bash
rideId                    taxiId                   isStart                       lon                       lat                   rideTime                   psgCnt
  2706                2013002631                      true                -73.961716                   40.8058     2013-01-01 00:10:00.0                         1
  2707                2013002632                      true                -73.987404                  40.77599     2013-01-01 00:10:00.0                         1
  2708                2013002633                      true                 -73.98752                 40.719883     2013-01-01 00:10:00.0                         1
  2709                2013002634                      true                 -73.99147                 40.712574     2013-01-01 00:10:00.0                         1
  2710                2013002635                      true                 -73.98552                 40.768192     2013-01-01 00:10:00.0                         1
  2711                2013002636                      true                -73.870865                 40.773773     2013-01-01 00:10:00.0                         1
  2712                2013002637                      true                 -73.96637                 40.794533     2013-01-01 00:10:00.0                         1
  2713                2013002638                      true                -74.009796                 40.738075     2013-01-01 00:10:01.0                         2
  2714                2013002639                      true                 -73.99565                  40.75974     2013-01-01 00:10:01.0                         1
  2715                2013002640                      true                 -74.00353                 40.732105     2013-01-01 00:10:01.0                         1
  2716                2013002641                      true                 -73.96548                 40.790794     2013-01-01 00:10:01.0                         1
  2717                2013002642                      true                 -74.00452                 40.742096     2013-01-01 00:10:01.0                         1
  1703                2013001680                     false                 -73.94827                 40.772167     2013-01-01 00:10:02.0                         3
  2718                2013002643                      true                 -73.99971                  40.71458     2013-01-01 00:10:02.0                         3
```

Flink 的 Web UI [http://localhost:8081](http://localhost:8081) 展示了所有正在运行的查询。

通过键入 `q` 来退出结果展示模式并结束查询。

# 停止培训环境

通过键入 `quit` 或 `exit` 来退出 SQL CLI 客户端。

培训环境可以通过如下命令来停止:

```bash
docker-compose down
```

# 问题排查

如果培训环境无响应了，可以重启 Docker 引擎，并提供更多的资源给 Docker。

我们在以 3-4 GB 内存和 3-4 CPU 核运行的 Docker 上拥有良好的体验。


