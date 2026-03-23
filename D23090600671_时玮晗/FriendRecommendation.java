/**
 * ===========================================================================
 * Hadoop MapReduce Friend Recommendation Algorithm - Optimized Version
 * ===========================================================================
 * 
 * [Objective]
 * Implement friend recommendation based on "mutual friends" principle.
 * If two users are not direct friends but share many mutual friends,
 * recommend them to become friends.
 * 
 * [Algorithm]
 * Input format: userID\tfriend1,friend2,friend3,...
 * Example: 0    1,2,3 means user 0's friends are 1, 2, 3
 * 
 * Map Phase:
 *   1. Emit direct friend marker: (fromUser, (toUser, -1))
 *   2. Emit potential recommendations: if B and C are both A's friends,
 *      recommend C to B (mutual friend A), and B to C
 * 
 * Combiner Phase (Optimization):
 *   Pre-aggregate locally to reduce Shuffle network traffic
 *   Merge multiple mutual friends into one record
 * 
 * Reduce Phase:
 *   1. Count mutual friends for each non-direct friend pair
 *   2. Filter out direct friends
 *   3. Sort by mutual friend count (descending)
 * 
 * [Optimizations]
 * 1. Combiner: Local pre-aggregation, reduces network transfer
 * 2. Optimized Writable: Supports batch transfer of mutual friends
 * 3. Configurable parameters: Custom max recommendation count
 * 4. Memory optimization: Use primitive arrays instead of ArrayList
 * 5. Input validation: Filter invalid IDs, duplicates, self-loops
 * 6. Result sorting: Mutual friends sorted by ID for verification
 * 
 * [Output Format]
 * userID    recommended1 (count: [mutual friends]),recommended2 (...),...
 * 
 * @author shiweihan, zhaoyuxi
 * @date 2025
 * @version 2.0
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

/**
 * MapReduce-based Social Network Friend Recommendation System
 * 
 * Core idea: If two users are not direct friends but share many mutual friends,
 * recommend them to become friends. Score = number of mutual friends.
 */
public class FriendRecommendation extends Configured implements Tool {

    // =========================================================================
    // Configuration Parameters
    // =========================================================================
    
    /** Configuration key for max recommendations */
    public static final String MAX_RECOMMENDATIONS = "friend.recommendation.max";
    
    /** Default max recommendations */
    public static final int DEFAULT_MAX_RECOMMENDATIONS = 10;

    // =========================================================================
    // Custom Writable Type - Optimized version with batch mutual friends
    // =========================================================================
    /**
     * FriendCountWritable - Optimized Version
     * 
     * Supports two modes:
     * 1. Single mutual friend: mutualFriends array length = 1
     * 2. Batch mutual friends: array contains multiple IDs (after Combiner)
     * 
     * user: recommended friend ID
     * isDirectFriend: flag indicating direct friendship
     * mutualFriends: array of mutual friend IDs
     */
    public static class FriendCountWritable implements Writable {
        private long user;              // Recommended friend ID
        private boolean isDirectFriend; // Is already a direct friend
        private long[] mutualFriends;   // Mutual friend ID array

        // Default constructor (required for Hadoop deserialization)
        public FriendCountWritable() {
            this.user = -1L;
            this.isDirectFriend = false;
            this.mutualFriends = new long[0];
        }

        // Constructor: direct friend marker
        public FriendCountWritable(long user, boolean isDirectFriend) {
            this.user = user;
            this.isDirectFriend = isDirectFriend;
            this.mutualFriends = new long[0];
        }

        // Constructor: single mutual friend
        public FriendCountWritable(long user, long mutualFriend) {
            this.user = user;
            this.isDirectFriend = false;
            this.mutualFriends = new long[]{mutualFriend};
        }

        // Constructor: batch mutual friends
        public FriendCountWritable(long user, long[] mutualFriends) {
            this.user = user;
            this.isDirectFriend = false;
            this.mutualFriends = mutualFriends;
        }

        // Getter methods
        public long getUser() { return user; }
        public boolean isDirectFriend() { return isDirectFriend; }
        public long[] getMutualFriends() { return mutualFriends; }

        // Setter method
        public void set(long user, boolean isDirectFriend, long[] mutualFriends) {
            this.user = user;
            this.isDirectFriend = isDirectFriend;
            this.mutualFriends = mutualFriends;
        }

        // Serialization
        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(user);
            out.writeBoolean(isDirectFriend);
            out.writeInt(mutualFriends.length);
            for (long mf : mutualFriends) {
                out.writeLong(mf);
            }
        }

        // Deserialization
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
    // Mapper Class
    // =========================================================================
    /**
     * Map Phase Logic:
     * 
     * Input: (line offset, "userID\tfriend1,friend2,...")
     * Output: (userID, FriendCountWritable(recommended, mutualFriend))
     * 
     * For each input line, emit two types of output:
     * 1. Direct friend marker: (fromUser, (toUser, isDirectFriend=true))
     *    Indicates fromUser and toUser are already friends
     * 
     * 2. Potential recommendation: for all friend pairs (toUser1, toUser2)
     *    - Emit (toUser1, (toUser2, fromUser))
     *    - Emit (toUser2, (toUser1, fromUser))
     *    Indicates toUser1 and toUser2 share mutual friend fromUser
     */
    public static class FriendMapper 
            extends Mapper<LongWritable, Text, LongWritable, FriendCountWritable> {

        private final LongWritable outKey = new LongWritable();
        private final FriendCountWritable outValue = new FriendCountWritable();

        @Override
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            // Parse input line, support space or tab delimiter
            String[] line = value.toString().trim().split("\\s+");
            if (line.length != 2) return;  // Format check

            long fromUser;
            try {
                fromUser = Long.parseLong(line[0]);
            } catch (NumberFormatException e) {
                return;  // Invalid user ID, skip
            }
            
            // Boundary check: filter invalid negative IDs
            if (fromUser < 0) return;
            
            if (line[1].trim().isEmpty()) return;  // No friends, skip

            String[] tokens = line[1].split(",");
            
            // Use LinkedHashSet for deduplication while preserving order
            Set<Long> toUserSet = new LinkedHashSet<>();

            // 1. Parse friend list with deduplication and validation
            for (String t : tokens) {
                if (t.trim().isEmpty()) continue;
                try {
                    long toUser = Long.parseLong(t.trim());
                    // Boundary check: filter negative IDs and self-loops
                    if (toUser >= 0 && toUser != fromUser) {
                        toUserSet.add(toUser);
                    }
                } catch (NumberFormatException e) {
                    continue;  // Invalid friend ID, skip
                }
            }
            
            // Convert to List for index access
            List<Long> toUsers = new ArrayList<>(toUserSet);
            
            // 2. Process direct friendships - emit direct friend markers
            for (Long toUser : toUsers) {
                outKey.set(fromUser);
                outValue.set(toUser, true, new long[0]);
                context.write(outKey, outValue);
            }

            // 3. Process second-degree friendships (potential recommendations)
            // Iterate all friend pairs, emit mutual friend info
            for (int i = 0; i < toUsers.size(); i++) {
                for (int j = i + 1; j < toUsers.size(); j++) {
                    long a = toUsers.get(i);
                    long b = toUsers.get(j);

                    // a and b share mutual friend fromUser
                    // Recommend b to a
                    outKey.set(a);
                    outValue.set(b, false, new long[]{fromUser});
                    context.write(outKey, outValue);

                    // Recommend a to b
                    outKey.set(b);
                    outValue.set(a, false, new long[]{fromUser});
                    context.write(outKey, outValue);
                }
            }
        }
    }

    // =========================================================================
    // Combiner Class - Key Optimization
    // =========================================================================
    /**
     * Combiner Phase Logic (Local Pre-aggregation):
     * 
     * Purpose: Reduce network transfer between Mapper and Reducer
     * 
     * For the same key (userID), merge records with same recommended user:
     * - If direct friend marker found, keep the marker
     * - Merge multiple mutual friend IDs into one array
     * 
     * Optimization Effect:
     * - Significantly reduces Shuffle data volume in large social networks
     * - Example: User A has 100 friends, generates C(100,2)=4950 pairs
     *   If multiple pairs point to same user, Combiner merges them
     */
    public static class FriendCombiner 
            extends Reducer<LongWritable, FriendCountWritable, LongWritable, FriendCountWritable> {

        private final FriendCountWritable outValue = new FriendCountWritable();

        @Override
        public void reduce(LongWritable key, Iterable<FriendCountWritable> values, Context context)
                throws IOException, InterruptedException {

            // Map: recommended user ID -> mutual friend list
            // null means already direct friends
            Map<Long, List<Long>> aggregated = new HashMap<>();

            for (FriendCountWritable val : values) {
                long toUser = val.getUser();
                
                if (val.isDirectFriend()) {
                    // Direct friend marker, set to null
                    aggregated.put(toUser, null);
                } else if (!aggregated.containsKey(toUser)) {
                    // New recommended user
                    List<Long> mutuals = new ArrayList<>();
                    for (long mf : val.getMutualFriends()) {
                        mutuals.add(mf);
                    }
                    aggregated.put(toUser, mutuals);
                } else if (aggregated.get(toUser) != null) {
                    // Exists and not direct friend, merge mutual friends
                    List<Long> mutuals = aggregated.get(toUser);
                    for (long mf : val.getMutualFriends()) {
                        mutuals.add(mf);
                    }
                }
                // If already marked as direct friend (null), ignore subsequent mutual friends
            }

            // Output aggregated results
            for (Map.Entry<Long, List<Long>> entry : aggregated.entrySet()) {
                long toUser = entry.getKey();
                List<Long> mutuals = entry.getValue();

                if (mutuals == null) {
                    // Direct friend marker
                    outValue.set(toUser, true, new long[0]);
                } else {
                    // Batch mutual friends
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
    // Reducer Class
    // =========================================================================
    /**
     * Reduce Phase Logic:
     * 
     * Input: (userID, [FriendCountWritable1, FriendCountWritable2, ...])
     * Output: (userID, "rec1 (count: [friends]),rec2 (...),...">
     * 
     * Processing steps:
     * 1. Iterate all values, build Map: recommended user -> Set of mutual friends
     * 2. If isDirectFriend=true found, mark as friend, don't recommend
     * 3. Sort by mutual friend count descending
     * 4. Limit max recommendation count (configurable)
     * 5. Format output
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

            // Map: recommended user ID -> mutual friend set
            // Use Set for deduplication (Combiner may produce duplicates)
            // null means already direct friend, don't recommend
            final Map<Long, Set<Long>> mutualFriends = new HashMap<>();

            // 1. Aggregate all mutual friend info
            for (FriendCountWritable val : values) {
                long toUser = val.getUser();

                if (val.isDirectFriend()) {
                    // Found direct friend, mark as null (don't recommend)
                    mutualFriends.put(toUser, null);
                } else if (!mutualFriends.containsKey(toUser)) {
                    // New recommended user
                    Set<Long> mutuals = new HashSet<>();
                    for (long mf : val.getMutualFriends()) {
                        mutuals.add(mf);
                    }
                    mutualFriends.put(toUser, mutuals);
                } else if (mutualFriends.get(toUser) != null) {
                    // Exists and not direct friend, merge mutual friends
                    Set<Long> mutuals = mutualFriends.get(toUser);
                    for (long mf : val.getMutualFriends()) {
                        mutuals.add(mf);
                    }
                }
                // If already marked null, ignore subsequent mutual friends
            }

            // 2. Build recommendable user list and sort
            List<Map.Entry<Long, Set<Long>>> recommendations = new ArrayList<>();
            for (Map.Entry<Long, Set<Long>> entry : mutualFriends.entrySet()) {
                if (entry.getValue() != null) {
                    recommendations.add(entry);
                }
            }

            // Sort: by mutual friend count descending, if equal then by user ID ascending
            Collections.sort(recommendations, new Comparator<Map.Entry<Long, Set<Long>>>() {
                @Override
                public int compare(Map.Entry<Long, Set<Long>> a, Map.Entry<Long, Set<Long>> b) {
                    int sizeCompare = Integer.compare(b.getValue().size(), a.getValue().size());
                    if (sizeCompare != 0) {
                        return sizeCompare;  // Mutual friend count descending
                    }
                    return Long.compare(a.getKey(), b.getKey());  // User ID ascending
                }
            });

            // 3. Limit max recommendations
            if (recommendations.size() > maxRecommendations) {
                recommendations = recommendations.subList(0, maxRecommendations);
            }

            // 4. Format output
            StringBuilder output = new StringBuilder();
            boolean first = true;
            
            for (Map.Entry<Long, Set<Long>> entry : recommendations) {
                if (!first) output.append(",");
                
                output.append(entry.getKey())
                      .append(" (")
                      .append(entry.getValue().size())
                      .append(": [");
                
                // Sort mutual friends list (consistent with doc example format)
                List<Long> sortedMutuals = new ArrayList<>(entry.getValue());
                Collections.sort(sortedMutuals);
                
                for (int i = 0; i < sortedMutuals.size(); i++) {
                    if (i > 0) output.append(", ");
                    output.append(sortedMutuals.get(i));
                }
                output.append("])");
                first = false;
            }

            // Only output users with recommendations
            if (output.length() > 0) {
                context.write(key, new Text(output.toString()));
            }
        }
    }

    // =========================================================================
    // Driver (Main Program) - Uses Tool interface for command line args
    // =========================================================================
    /**
     * Configure and run MapReduce job
     * 
     * Usage: 
     *   hadoop jar FriendRecommendation.jar FriendRecommendation input output
     *   hadoop jar FriendRecommendation.jar FriendRecommendation input output -D friend.recommendation.max=5
     * 
     * @param args args[0]: input path, args[1]: output path
     */
    @Override
    public int run(String[] args) throws Exception {
        // Parameter check
        if (args.length < 2) {
            System.err.println("Usage: FriendRecommendation <input path> <output path>");
            System.err.println("Optional: -D friend.recommendation.max=<number>");
            return -1;
        }

        // Get configuration
        Configuration conf = getConf();
        Job job = Job.getInstance(conf, "Friend Recommendation - MapReduce (Optimized)");

        // Set main class
        job.setJarByClass(FriendRecommendation.class);
        
        // Set Mapper, Combiner, and Reducer
        job.setMapperClass(FriendMapper.class);
        job.setCombinerClass(FriendCombiner.class);  // Key optimization: add Combiner
        job.setReducerClass(FriendReducer.class);

        // Set Map output types (important: not default types)
        job.setMapOutputKeyClass(LongWritable.class);
        job.setMapOutputValueClass(FriendCountWritable.class);

        // Set final output types
        job.setOutputKeyClass(LongWritable.class);
        job.setOutputValueClass(Text.class);

        // Set input/output paths
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        // Run job and wait for completion
        return job.waitForCompletion(true) ? 0 : 1;
    }

    /**
     * Program entry point
     */
    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new FriendRecommendation(), args);
        System.exit(exitCode);
    }
}
