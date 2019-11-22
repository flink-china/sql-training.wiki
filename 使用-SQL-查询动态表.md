# 使用 SQL 查询动态表

本课程将讨论如何编写 SQL 查询来处理流数据。

特定的，你讲学到：

* Flink 的*动态表*的概念
* 流-表的互转
* SQL 中 Event-Time 与 Processing-Time 的处理
* 支持的 window 操作
* 理解 query 状态的管理
* 算子以及 Append-only 和 Update 流

# 动手练习

这些练习将会教会你如何在数据流上编写流式以及物化查询。

## 流式查询

下面的练习基于事件发生的时间来处理数据。查询会消费一个 _append-only_ 的流，并产生一个 _append-only_ 的流。更新和删除不会发生。

### 窗口的车辆数

为了持续地监测城市的出租车交通状况，统计每个区域每5分钟到达与离开的车辆数。

我们只关心开始与结束都发生在纽约市的事件，以及至少有5辆到达或离开车辆的区域。

<details>
<summary>点击获取提示。</summary>

----
* 使用提供的 `toAreaId` 来转换坐标（经度、维度） 到区域 id。
----
</details>

<br>

输出应该如下所示：

```
area         isStart      t                             cnt
49282        true         2013-01-01 00:05:00.0           6
45881        true         2013-01-01 00:05:00.0           8
51781        true         2013-01-01 00:05:00.0           8
49551        true         2013-01-01 00:05:00.0           7
48540        true         2013-01-01 00:10:00.0           6
51795        true         2013-01-01 00:10:00.0           6
47550        true         2013-01-01 00:10:00.0           6
54285        true         2013-01-01 00:10:00.0           8
51781        true         2013-01-01 00:10:00.0          17
45548        true         2013-01-01 00:10:00.0          14
```

其中`t`列代表每5分钟窗口的结束时间。

<details>
<summary>点击查看答案。</summary>

----
```sql
SELECT
  toAreaId(lon, lat) AS area,
  isStart,
  TUMBLE_END(rideTime, INTERVAL '5' MINUTE) AS t,
  COUNT(*) AS cnt
FROM Rides
WHERE isInNYC(lon, lat)
GROUP BY
  toAreaId(lon, lat),
  isStart,
  TUMBLE(rideTime, INTERVAL '5' MINUTE)
HAVING COUNT(*) >= 5;
```

该查询首先过滤了那些未发生在纽约市的事件。它使用了一个 5 分钟的 tumbling window，作用在 `rideTime` 这个 time attribute 之上。结果根据  area  id，`isStart` 标记，以及 tumbling window 来分组。对于每个分组，我们返回了 area  id，`isStart` 标记，以及窗口的结束边界，还有聚合的统计数。我们只返回统计数等于或大于5的结果。

----
</details>

## 物化查询

下面的练习会在处理数据的同时持续地更新结果。查询生成了更新以及删除。

### 每个乘车人数对应的车辆数

对于本练习，你需要计算每个乘车人数对应的车辆数，也就是，乘车人数为1的车子有多少辆，乘车人数为2的车子有多少辆，乘车人数为3的车子有多少辆......

我们只关系发生在纽约市的车辆数。

<details>
<summary>点击查看提示。</summary>

----
* 每个车辆都由两个事件代表。过滤掉结束的事件，以得到准确的计数。
----
</details>

<br>

输出如下所示：

```
psgCnt         cnt
     4        6051
     2       31063
     3       10812
     6        5408
     5       11031
     1      100367
```

<details>
<summary>点击查看结果.</summary>

----
```sql
SELECT
  psgCnt,
  COUNT(*) AS cnt
FROM Rides
WHERE isInNYC(lon, lat) AND isStart
GROUP BY
  psgCnt;
```

----
</details>

### 每个区域每个小时的车辆数

在本练习中我们想统计每一个区域在一天的每个小时段中到达与离开的车辆总数，也就是，每个区域在所有天发生在0点到1点，1点到2点，2点到3点....的总车辆数。因此我们不想要每天的一个数目，而是所有天的每个小时段。 

我们仅关心开始或结束于纽约的事件。为了限制结果的大小，仅返回超过60个事件的区域。

<details>
<summary>点击查看提示。</summary>

----
* 该查询与之前的 _窗口的车辆数_ 练习很像，不过主要区别在 GROUP BY 语句块，因为它会更新每天之前的统计数。
* 使用内置的 `HOUR` 函数来抽取事件戳的小时。
* 使用提供的 `toAreaId` 来转换坐标到 area id。

----
</details>

<br>

输出如下所示：

```
area       isStart     hourOfDay        cnt
49551      false       0                85
49789       true       0                64
48806       true       0                75
50044      false       0                62
52543       true       0                67
49792      false       1                77
48559       true       1               114
48808       true       1               100
```

<details>
<summary>点击查看答案。</summary>

----
```sql
SELECT
  toAreaId(lon, lat) AS area,
  isStart,
  HOUR(rideTime) AS hourOfDay,
  COUNT(*) AS cnt
FROM Rides
WHERE isInNYC(lon, lat)
GROUP BY
  toAreaId(lon, lat),
  isStart,
  HOUR(rideTime)
HAVING COUNT(*) > 60;
```

该查询是一个典型的  `SELECT FROM GROUP BY` 查询。在过滤了纽约车辆后，将结果按照 area id，`isStart`标记，以及小时段（使用`HOUR(timestamp)`计算而来）来分组。通过使用 `HAVING`子句，来只返回超过60的统计结果。
----
</details>

## 合并流式与物化操作

下面的练习在处理流式操作的数据时会持续地更新结果。查询会生成更新和删除。

### Average Number of Persons Leaving an Area Per Hour

For this exercise, you should compute for each area in New York City the average number of persons that are leaving the area per hour.

<details>
<summary>Click here for hints.</summary>

----
* Each ride is represented by two events. Filter out all end events for accurate counts.
* Use the provided `toAreaId` to convert coordinates to an area id.
* Compute the result in two steps: First compute for every hour the number of leaving passengers per area; second compute for each area the average number of leaving passengers per hour using the first result.
----
</details>

<br>
The output should look similar to:

```
area             avgPsgLeaving
46568 1.7083333333333333333333~
47559 0.7916666666666666666666~
36313 0.0833333333333333333333~
49106 0.0416666666666666666666~
48792                       0.5
55325 0.0833333333333333333333~
37570                     0.375
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT
  area,
  SUM(psgSum)/24.0 AS avgPsgLeaving
FROM
  (SELECT 
     toAreaId(lon, lat) AS area,
     TUMBLE_END(rideTime ,INTERVAL '1' HOUR) AS t,
     SUM(psgCnt) AS psgSum
   FROM 
     Rides
   WHERE 
     isStart AND isInNYC(lon, lat)
   GROUP BY
     toAreaId(lon, lat),
     TUMBLE(rideTime, INTERVAL '1' HOUR))
GROUP BY
  area;
```

The query defines a subquery which uses an hourly tumbling window to compute every hour the number of passengers leaving an area. The subquery produces a streaming result that is grouped by area to compute for every area the average number of people leaving per hour.

----
</details>

## Bonus

### Areas with Leaving People

In this exercise we want to return the areas from which more than 10 people left by taxi in the last 10 minutes. Return for each departure (start) event the area id, the timestamp, and the number of people that left the area in the last 10 minutes, if more than 10 people left.

We are only interested in rides that depart from New York City.

<details>
<summary>Click here for hints.</summary>

----
* First, filter for ride start events that happened in New York City.
* Because the query should return a new row with an updated count whenever a new start event arrives, use an `OVER` window to compute the running count per departure area.

----
</details>

<br>
The output should look similar to:

```
areaId                  rideTime       peopleCnt
  45881     2013-01-01 00:00:56.0              12
  45881     2013-01-01 00:01:02.0              14
  53283     2013-01-01 00:02:00.0              11
8252892     2013-01-01 00:02:33.0              11
8252892     2013-01-01 00:02:41.0              12
8252892     2013-01-01 00:02:55.0              13
8252892     2013-01-01 00:03:00.0              18
8252892     2013-01-01 00:03:00.0              18
  41819     2013-01-01 00:03:00.0              12
  45631     2013-01-01 00:03:00.0              13
  45881     2013-01-01 00:03:07.0              18
```

<details>
<summary>Click to see the solution.</summary>

----
```sql
SELECT
  areaId,
  rideTime,
  peopleCnt
FROM
  (
    SELECT
      areaId,
      rideTime,
      SUM(psgCnt) OVER w AS peopleCnt
    FROM
      (SELECT toAreaId(lon, lat) AS areaId, rideTime, psgCnt FROM Rides WHERE isStart)
    WINDOW w AS (
      PARTITION BY areaId
      ORDER BY rideTime RANGE BETWEEN INTERVAL '10' MINUTE PRECEDING AND CURRENT ROW
    )
  )
WHERE peopleCnt > 10;
```

The subquery returns all start events with a converted area id. 

The result of the subquery is ordered by time (`rideTime`) and partitioned by area id to compute a running sum of all passengers that left the area within the last 10 minutes. 

Filter the result on records with a leaving persons count of at least 10.

----
</details>


