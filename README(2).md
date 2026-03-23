Hadoop MapReduce 好友推荐算法

本项目基于 Hadoop MapReduce 的社交网络好友推荐算法实现。按“共同好友”原则为每个用户推荐可能认识的人，并通过 Combiner、本地对象复用与自定义 Writable 等手段显著降低 Shuffle 传输与内存开销。在Stanford SNAP的LiveJournal数据集上实现了46.1%的Shuffle数据量减少。

<p align="left">
  <a href="https://www.java.com/"><img alt="Java" src="https://img.shields.io/badge/Java-8%2B-blue" /></a>
  <a href="https://hadoop.apache.org/releases.html"><img alt="Hadoop" src="https://img.shields.io/badge/Hadoop-3.x-green" /></a>
  <a href="#"><img alt="License" src="https://img.shields.io/badge/License-MIT-lightgrey" /></a>
</p>

目录
- [功能特点]
- [文件清单]
- [数据内容]
- [环境要求]
- [示例代码]
- [输出示例]
- [项目目录结构]
- [故障排查]
- [作者信息]

功能特点
- 共同好友推荐：对于非直接好友，按“共同好友数量”进行推荐与排序。
- Combiner 预聚合：在 Map 端合并相同推荐对的共同好友，显著减少网络传输。
- 自定义 Writable：`FriendCountWritable` 支持打包多个共同好友，降低序列化开销。
- 参数可配：`-D friend.recommendation.max=N` 控制单用户最大推荐数（将最大推荐数量设置为5）。
- 内存优化：Mapper/Combiner 复用对象，`long[]` 代替集合以降低 GC 压力。
- 结果友好：输出包含推荐目标与共同好友数量、明细列表。

文件清单
FriendRecommendation.java：源代码文件
FriendRecommendation.jar：可执行JAR包
input_sample.txt：小规模测试数据集（7个用户）
soc-LiveJournal1Adj.txt：大规模真实数据集（Stanford SNAP，49,995用户）
README.md：程序运行说明文档

数据内容
小规模示例数据集（input_sample.txt）：用户数：7，文件大小：<1KB
    0    1,2,3
    1    0,2,3,4,5
    2    0,1,4
    3    0,1,4
    4    1,2,3
    5    1,6
    6    5
LiveJournal社交网络数据集（soc-LiveJournal1Adj.txt）：用户数：49995，文件大小：18.9MB
    数据来源：https://snap.stanford.edu/data/soc-LiveJournal1.html

环境要求
Hadoop版本：3.4.2
Java版本：JDK 1.8或更高
运行模式：Docker集群（4节点：node-a, b, c, d）

示例代码
1.在Windows PowerShell中执行以下命令：
docker cp "C:\Users\<用户名>\Downloads\FriendRecommendation.java" node-a:/home/hadoop/
docker cp "C:\Users\<用户名>\Downloads\input_sample.txt" node-a:/home/hadoop/
docker cp "C:\Users\<用户名>\Downloads\soc-LiveJournal1Adj.txt" node-a:/home/hadoop/

2.进入容器并编译
# 进入容器
docker exec -it node-a bash

# 切换到工作目录
cd /home/hadoop

# 设置Hadoop类路径
export HADOOP_CLASSPATH=$(hadoop classpath)

# 编译源代码
javac -classpath $HADOOP_CLASSPATH -d . FriendRecommendation.java

# 打包JAR文件
jar -cvf FriendRecommendation.jar FriendRecommendation*.class

3.运行小规模数据集测试（正确性验证）
# 创建HDFS输入目录
hdfs dfs -mkdir -p /user/hadoop/sample_input

# 上传小规模测试数据
hdfs dfs -put input_sample.txt /user/hadoop/sample_input/

# 删除旧输出目录（如果存在）
hdfs dfs -rm -r -f /user/hadoop/sample_output

# 运行MapReduce作业
hadoop jar FriendRecommendation.jar FriendRecommendation \
    /user/hadoop/sample_input \
    /user/hadoop/sample_output

# 查看输出结果
hdfs dfs -cat /user/hadoop/sample_output/part-r-00000

预期输出结果：
0    4 (3: [1, 2, 3]),5 (1: [1])
1    6 (1: [5])
2    3 (3: [0, 1, 4]),5 (1: [1])
3    2 (3: [0, 1, 4]),5 (1: [1])
4    0 (3: [1, 2, 3]),5 (1: [1])
5    0 (1: [1]),2 (1: [1]),3 (1: [1]),4 (1: [1])
6    1 (1: [5])

4.运行大规模数据集测试（性能评估）
# 创建HDFS输入目录
hdfs dfs -mkdir -p /user/hadoop/friend_input

# 上传LiveJournal数据集
hdfs dfs -put soc-LiveJournal1Adj.txt /user/hadoop/friend_input/

# 验证上传成功
hdfs dfs -ls /user/hadoop/friend_input/

# 删除旧输出目录（如果存在）
hdfs dfs -rm -r -f /user/hadoop/friend_output

# 运行MapReduce作业
hadoop jar FriendRecommendation.jar FriendRecommendation \
    /user/hadoop/friend_input \
    /user/hadoop/friend_output

# 查看部分输出结果
hdfs dfs -cat /user/hadoop/friend_output/part-r-00000 | head -50

# 将结果下载到本地
hdfs dfs -get /user/hadoop/friend_output/part-r-00000 output.txt

性能数据
Map阶段
    输入记录数：49,995
    输出记录数：23,570,682
    输出数据量：678.3 MB
    执行时间：45.07 秒

Combiner阶段
    输入记录数：39,877,563
    输出记录数：29,022,673
    优化比例：27.2%

Reduce阶段
    输入记录数：12,715,792
    输出记录数：49,023
    执行时间：12.28 秒

总体
    总执行时间：约57秒
    Shuffle优化比例：46.1%

输出示例
输出格式为：<用户ID>\t<推荐好友1 (共同好友数: [共同好友列表]),推荐好友2 (...),...>
0    4 (3: [1, 2, 3]),5 (1: [1])
表示向用户0推荐用户4（有3个共同好友：1、2、3）和用户5（有1个共同好友：1）。推荐列表按共同好友数量降序排列。

项目目录结构

故障排查
Q1: 输出目录已存在怎么办？
A: 运行前使用 hdfs dfs -rm -r -f /user/hadoop/friend_output 删除旧输出目录。
Q2: 如何查看作业运行状态？
A: 访问 http://node-a:8088 查看YARN资源管理器界面，或访问 http://node-a:9870 查看HDFS文件系统。
Q3: 编译时找不到Hadoop类怎么办？
A: 确保已执行 export HADOOP_CLASSPATH=$(hadoop classpath) 设置类路径。

作者信息
作者：时玮晗、赵屿溪
单位：澳门城市大学
课程：大数据处理与应用基础
日期：2025年12月



