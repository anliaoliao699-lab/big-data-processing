/**
 * ===========================================================================
 * Hadoop MapReduce 好友推荐算法 (Friend Recommendation) - 优化版
 * ===========================================================================
 * 
 * 【实验目标】
 * 基于"共同好友"原理，实现社交网络中的好友推荐功能。
 * 如果两个用户不是直接好友，但拥有很多共同好友，系统将推荐他们成为好友。
 * 
 * 【算法原理】
 * 输入格式: <用户ID>\t<好友1,好友2,好友3,...>
 * 
 * 例如: 0    1,2,3 表示用户0的好友是1,2,3
 * 
 * Map阶段:
 *   1. 发出直接好友标记: <fromUser, (toUser, -1)> 表示已是好友
 *   2. 发出潜在推荐: 如果B和C都是A的好友，则向B推荐C（共同好友A），向C推荐B
 * 
 * Combiner阶段 (优化点):
 *   在本地预聚合相同key的推荐信息，减少Shuffle阶段的网络传输量
 *   将多个共同好友合并为一条记录，显著减少中间数据量
 * 
 * Reduce阶段:
 *   1. 统计每对非直接好友的共同好友数量
 *   2. 过滤已是直接好友的用户对
 *   3. 按共同好友数量降序排序输出推荐列表
 * 
 * 【优化特性】
 * 1. Combiner: 本地预聚合，减少网络传输
 * 2. 优化的Writable: 支持批量传输多个共同好友
 * 3. 可配置参数: 支持自定义最大推荐数量
 * 4. 内存优化: 使用基本类型数组替代ArrayList减少内存开销
 * 
 * 【输出格式】
 * <用户ID>    <推荐好友1 (共同好友数: [共同好友列表])>,<推荐好友2 (...)>,...
 * 
 * @author Your Name
 * @date 2024
 */

import java.io.*;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class FriendRecommendation extends Configured implements Tool {

    // 配置参数键名
    public static final String MAX_RECOMMENDATIONS = "friend.recommendation.max";
    public static final int DEFAULT_MAX_RECOMMENDATIONS = 10;

    // =========================================================================
    // 自定义 Writable 类型 - 优化版本，支持批量共同好友
    // =========================================================================
    /**
     * FriendCountWritable - 优化版本
     * 
     * 支持两种模式:
     * 1. 单个共同好友: mutualFriends数组长度为1
     * 2. 批量共同好友: mutualFriends数组包含多个ID (Combiner聚合后)
     * 
     * user: 推荐的好友ID
     * isDirectFriend: 是否已是直接好友的标记
     * mutualFriends: 共同好友ID数组
     */
    public static class FriendCountWritable implements Writable {
        private long user;              // 推荐的好友ID
        private boolean isDirectFriend; // 是否已是直接好友
        private long[] mutualFriends;   // 共同好友ID数组

        // 默认构造函数（Hadoop反序列化必需）
        public FriendCountWritable() {
            this.user = -1L;
            this.isDirectFriend = false;
            this.mutualFriends = new long[0];
        }

        // 构造函数：直接好友标记
        public FriendCountWritable(long user, boolean isDirectFriend) {
            this.user = user;
            this.isDirectFriend = isDirectFriend;
            this.mutualFriends = new long[0];
        }

        // 构造函数：单个共同好友
        public FriendCountWritable(long user, long mutualFriend) {
            this.user = user;
            this.isDirectFriend = false;
            this.mutualFriends = new long[]{mutualFriend};
        }

        // 构造函数：批量共同好友
        public FriendCountWritable(long user, long[] mutualFriends) {
            this.user = user;
            this.isDirectFriend = false;
            this.mutualFriends = mutualFriends;
        }

        // Getter方法
        public long getUser() { return user; }
        public boolean isDirectFriend() { return isDirectFriend; }
        public long[] getMutualFriends() { return mutualFriends; }

        // Setter方法
        public void set(long user, boolean isDirectFriend, long[] mutualFriends) {
            this.user = user;
            this.isDirectFriend = isDirectFriend;
            this.mutualFriends = mutualFriends;
        }

        // 序列化方法
        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(user);
            out.writeBoolean(isDirectFriend);
            out.writeInt(mutualFriends.length);
            for (long mf : mutualFriends) {
                out.writeLong(mf);
            }
        }

        // 反序列化方法
        @Override
        public void readFields(DataInput in) throws IOException {
            user = in.readLong();
            isDirectFriend = in.readBoolean();
            int len = in.readInt();
            mutualFriends = new long[len];
            for (int i = 0; i < len; i++) {
                mutualFriends[i] = in.readLong();
            }
        }

        @Override
        public String toString() {
            return "toUser:" + user + " direct:" + isDirectFriend + 
                   " mutuals:" + Arrays.toString(mutualFriends);
        }
    }

    // =========================================================================
    // Mapper 类
    // =========================================================================
    /**
     * Map阶段处理逻辑：
     * 
     * 输入: <行偏移量, "用户ID\t好友1,好友2,...">
     * 输出: <用户ID, FriendCountWritable(推荐用户, 共同好友)>
     * 
     * 对于每一行输入，执行两种输出：
     * 1. 直接好友标记: <fromUser, (toUser, isDirectFriend=true)> 
     *    表示fromUser和toUser已是好友，不应相互推荐
     * 
     * 2. 潜在推荐: 对于fromUser的所有好友组合(toUser1, toUser2)
     *    - 输出 <toUser1, (toUser2, fromUser)> 
     *    - 输出 <toUser2, (toUser1, fromUser)>
     *    表示toUser1和toUser2有共同好友fromUser
     */
    public static class FriendMapper 
            extends Mapper<LongWritable, Text, LongWritable, FriendCountWritable> {

        private final LongWritable outKey = new LongWritable();
        private final FriendCountWritable outValue = new FriendCountWritable();

        @Override
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            // 解析输入行，支持空格或制表符分隔
            String[] line = value.toString().trim().split("\\s+");
            if (line.length != 2) return;  // 格式检查

            long fromUser = Long.parseLong(line[0]);
            if (line[1].trim().isEmpty()) return;  // 无好友则跳过

            String[] tokens = line[1].split(",");
            List<Long> toUsers = new ArrayList<>();

            // 1. 处理直接好友关系 - 发出直接好友标记
            for (String t : tokens) {
                if (t.trim().isEmpty()) continue;
                long toUser = Long.parseLong(t.trim());
                toUsers.add(toUser);

                // 发出直接好友标记
                outKey.set(fromUser);
                outValue.set(toUser, true, new long[0]);
                context.write(outKey, outValue);
            }

            // 2. 处理二度好友关系（潜在推荐）
            // 遍历所有好友组合，发出共同好友信息
            for (int i = 0; i < toUsers.size(); i++) {
                for (int j = i + 1; j < toUsers.size(); j++) {
                    long a = toUsers.get(i);
                    long b = toUsers.get(j);

                    // a 和 b 有共同好友 fromUser
                    // 向 a 推荐 b
                    outKey.set(a);
                    outValue.set(b, false, new long[]{fromUser});
                    context.write(outKey, outValue);

                    // 向 b 推荐 a
                    outKey.set(b);
                    outValue.set(a, false, new long[]{fromUser});
                    context.write(outKey, outValue);
                }
            }
        }
    }

    // =========================================================================
    // Combiner 类 - 关键优化点
    // =========================================================================
    /**
     * Combiner阶段处理逻辑 (本地预聚合):
     * 
     * 目的: 减少Mapper到Reducer之间的网络传输量
     * 
     * 对于同一个key (用户ID)，将相同推荐用户的多条记录合并:
     * - 如果发现直接好友标记，保留该标记
     * - 将多个共同好友ID合并到一个数组中
     * 
     * 优化效果:
     * - 在大规模社交网络数据中，可显著减少Shuffle阶段的数据量
     * - 例如：用户A有100个好友，则产生C(100,2)=4950对推荐
     *   如果多对推荐指向同一用户，Combiner可将其合并
     */
    public static class FriendCombiner 
            extends Reducer<LongWritable, FriendCountWritable, LongWritable, FriendCountWritable> {

        private final FriendCountWritable outValue = new FriendCountWritable();

        @Override
        public void reduce(LongWritable key, Iterable<FriendCountWritable> values, Context context)
                throws IOException, InterruptedException {

            // Map<推荐用户ID, 共同好友列表>
            // null表示已是直接好友
            Map<Long, List<Long>> aggregated = new HashMap<>();

            for (FriendCountWritable val : values) {
                long toUser = val.getUser();
                
                if (val.isDirectFriend()) {
                    // 直接好友标记，设为null
                    aggregated.put(toUser, null);
                } else if (!aggregated.containsKey(toUser)) {
                    // 新的推荐用户
                    List<Long> mutuals = new ArrayList<>();
                    for (long mf : val.getMutualFriends()) {
                        mutuals.add(mf);
                    }
                    aggregated.put(toUser, mutuals);
                } else if (aggregated.get(toUser) != null) {
                    // 已存在且不是直接好友，合并共同好友
                    List<Long> mutuals = aggregated.get(toUser);
                    for (long mf : val.getMutualFriends()) {
                        mutuals.add(mf);
                    }
                }
                // 如果已标记为直接好友(null)，忽略后续的共同好友
            }

            // 输出聚合后的结果
            for (Map.Entry<Long, List<Long>> entry : aggregated.entrySet()) {
                long toUser = entry.getKey();
                List<Long> mutuals = entry.getValue();

                if (mutuals == null) {
                    // 直接好友标记
                    outValue.set(toUser, true, new long[0]);
                } else {
                    // 批量共同好友
                    long[] mutualArray = new long[mutuals.size()];
                    for (int i = 0; i < mutuals.size(); i++) {
                        mutualArray[i] = mutuals.get(i);
                    }
                    outValue.set(toUser, false, mutualArray);
                }
                context.write(key, outValue);
            }
        }
    }

    // =========================================================================
    // Reducer 类
    // =========================================================================
    /**
     * Reduce阶段处理逻辑：
     * 
     * 输入: <用户ID, [FriendCountWritable1, FriendCountWritable2, ...]>
     * 输出: <用户ID, "推荐好友1 (共同好友数: [好友列表]),推荐好友2 (...),...">
     * 
     * 处理步骤：
     * 1. 遍历所有value，构建 Map<推荐用户, Set<共同好友>>
     * 2. 如果发现 isDirectFriend=true，标记为已是好友，不推荐
     * 3. 按共同好友数量降序排序
     * 4. 限制最大推荐数量（可配置）
     * 5. 格式化输出结果
     */
    public static class FriendReducer 
            extends Reducer<LongWritable, FriendCountWritable, LongWritable, Text> {

        private int maxRecommendations;

        @Override
        protected void setup(Context context) {
            Configuration conf = context.getConfiguration();
            maxRecommendations = conf.getInt(MAX_RECOMMENDATIONS, DEFAULT_MAX_RECOMMENDATIONS);
        }

        @Override
        public void reduce(LongWritable key, Iterable<FriendCountWritable> values, Context context)
                throws IOException, InterruptedException {

            // Map<推荐用户ID, 共同好友集合>
            // 使用Set去重（Combiner可能产生重复）
            // null表示已是直接好友，不推荐
            final Map<Long, Set<Long>> mutualFriends = new HashMap<>();

            // 1. 聚合所有共同好友信息
            for (FriendCountWritable val : values) {
                long toUser = val.getUser();

                if (val.isDirectFriend()) {
                    // 发现已是直接好友，标记为null（不推荐）
                    mutualFriends.put(toUser, null);
                } else if (!mutualFriends.containsKey(toUser)) {
                    // 新的推荐用户
                    Set<Long> mutuals = new HashSet<>();
                    for (long mf : val.getMutualFriends()) {
                        mutuals.add(mf);
                    }
                    mutualFriends.put(toUser, mutuals);
                } else if (mutualFriends.get(toUser) != null) {
                    // 已存在且不是直接好友，合并共同好友
                    Set<Long> mutuals = mutualFriends.get(toUser);
                    for (long mf : val.getMutualFriends()) {
                        mutuals.add(mf);
                    }
                }
                // 如果已标记为null，忽略后续共同好友
            }

            // 2. 构建可推荐用户列表并排序
            List<Map.Entry<Long, Set<Long>>> recommendations = new ArrayList<>();
            for (Map.Entry<Long, Set<Long>> entry : mutualFriends.entrySet()) {
                if (entry.getValue() != null) {
                    recommendations.add(entry);
                }
            }

            // 排序：按共同好友数量降序，数量相同则按用户ID升序
            Collections.sort(recommendations, new Comparator<Map.Entry<Long, Set<Long>>>() {
                @Override
                public int compare(Map.Entry<Long, Set<Long>> a, Map.Entry<Long, Set<Long>> b) {
                    int sizeCompare = Integer.compare(b.getValue().size(), a.getValue().size());
                    if (sizeCompare != 0) {
                        return sizeCompare;  // 共同好友数降序
                    }
                    return Long.compare(a.getKey(), b.getKey());  // 用户ID升序
                }
            });

            // 3. 限制最大推荐数量
            if (recommendations.size() > maxRecommendations) {
                recommendations = recommendations.subList(0, maxRecommendations);
            }

            // 4. 格式化输出
            StringBuilder output = new StringBuilder();
            boolean first = true;
            
            for (Map.Entry<Long, Set<Long>> entry : recommendations) {
                if (!first) output.append(",");
                
                output.append(entry.getKey())
                      .append(" (")
                      .append(entry.getValue().size())
                      .append(": [");
                
                // 共同好友列表排序（与文档示例格式一致）
                List<Long> sortedMutuals = new ArrayList<>(entry.getValue());
                Collections.sort(sortedMutuals);
                
                for (int i = 0; i < sortedMutuals.size(); i++) {
                    if (i > 0) output.append(", ");
                    output.append(sortedMutuals.get(i));
                }
                output.append("])");
                first = false;
            }

            // 只输出有推荐结果的用户
            if (output.length() > 0) {
                context.write(key, new Text(output.toString()));
            }
        }
    }

    // =========================================================================
    // 主程序（Driver）- 使用 Tool 接口支持命令行参数
    // =========================================================================
    /**
     * 配置并运行 MapReduce 作业
     * 
     * 使用方法: 
     *   hadoop jar FriendRecommendation.jar FriendRecommendation <input> <output>
     *   hadoop jar FriendRecommendation.jar FriendRecommendation <input> <output> -D friend.recommendation.max=5
     * 
     * @param args args[0]: 输入路径, args[1]: 输出路径
     */
    @Override
    public int run(String[] args) throws Exception {
        // 参数检查
        if (args.length < 2) {
            System.err.println("Usage: FriendRecommendation <input path> <output path>");
            System.err.println("Optional: -D friend.recommendation.max=<number>");
            return -1;
        }

        // 获取配置
        Configuration conf = getConf();
        Job job = Job.getInstance(conf, "Friend Recommendation - MapReduce (Optimized)");

        // 设置主类
        job.setJarByClass(FriendRecommendation.class);
        
        // 设置Mapper、Combiner和Reducer
        job.setMapperClass(FriendMapper.class);
        job.setCombinerClass(FriendCombiner.class);  // 关键优化：添加Combiner
        job.setReducerClass(FriendReducer.class);

        // 设置Map输出类型（重要：因为不是默认类型）
        job.setMapOutputKeyClass(LongWritable.class);
        job.setMapOutputValueClass(FriendCountWritable.class);

        // 设置最终输出类型
        job.setOutputKeyClass(LongWritable.class);
        job.setOutputValueClass(Text.class);

        // 设置输入输出路径
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        // 运行作业并等待完成
        return job.waitForCompletion(true) ? 0 : 1;
    }

    /**
     * 程序入口点
     */
    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new FriendRecommendation(), args);
        System.exit(exitCode);
    }
}