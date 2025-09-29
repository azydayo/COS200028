package edu.swin.assignment1;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

/**
 * Driver for Assignment 1:
 * Runs Job 1 (filter + count) and Job 2 (sort by count).
 */
public class Driver {

    public static class TermCountToCountTermMapper extends Mapper<LongWritable, Text, IntWritable, Text> {
        private final IntWritable countOut = new IntWritable();
        private final Text termOut = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context ctx)
                throws java.io.IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;
            int tab = line.lastIndexOf('\t');
            if (tab < 0) return;
            String term = line.substring(0, tab);
            String countStr = line.substring(tab + 1).trim();
            try {
                int count = Integer.parseInt(countStr);
                countOut.set(count);
                termOut.set(term);
                ctx.write(countOut, termOut);
            } catch (NumberFormatException ignored) {}
        }
    }

    public static class CountKeyReducer extends Reducer<IntWritable, Text, Text, IntWritable> {
        private final IntWritable countOut = new IntWritable();

        @Override
        protected void reduce(IntWritable key, Iterable<Text> values, Context ctx)
                throws java.io.IOException, InterruptedException {
            countOut.set(key.get());
            for (Text term : values) {
                ctx.write(term, countOut);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] otherArgs = new GenericOptionsParser(conf, args).getRemainingArgs();
        if (otherArgs.length != 3) {
            System.err.println("Usage: hadoop jar Assignment1.jar edu.swin.assignment1.Driver <input> <out1> <out2>");
            System.exit(2);
        }

        String input = otherArgs[0];
        String out1 = otherArgs[1];
        String out2 = otherArgs[2];

        System.out.println("====== COS20028 Assignment 1 ======");
        System.out.println("Student: Nguyen Thien Khanh (ID: 105551558)");
        System.out.println("===================================");

        // --- Job 1: Filter + Count ---
        Job job1 = Job.getInstance(conf, "Job1-FilterCount");
        job1.setJarByClass(Driver.class);
        job1.setMapperClass(FilterCountMapper.class);
        job1.setCombinerClass(SumReducer.class);
        job1.setReducerClass(SumReducer.class);
        job1.setMapOutputKeyClass(Text.class);
        job1.setMapOutputValueClass(IntWritable.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(IntWritable.class);
        TextInputFormat.addInputPath(job1, new Path(input));
        TextOutputFormat.setOutputPath(job1, new Path(out1));

        if (!job1.waitForCompletion(true)) System.exit(1);

        Counter singletons = job1.getCounters()
                .findCounter(SumReducer.TermCounters.SINGLETON_TERMS);
        long singletonCount = singletons.getValue();
        System.out.println("Singleton terms (count == 1): " + singletonCount);

        // --- Job 2: Sort by Count ---
        Job job2 = Job.getInstance(conf, "Job2-SortByCountDesc");
        job2.setJarByClass(Driver.class);
        job2.setMapperClass(TermCountToCountTermMapper.class);
        job2.setMapOutputKeyClass(IntWritable.class);
        job2.setMapOutputValueClass(Text.class);
        job2.setReducerClass(CountKeyReducer.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(IntWritable.class);
        job2.setSortComparatorClass(CountDescComparator.class);
        job2.setNumReduceTasks(1);
        TextInputFormat.addInputPath(job2, new Path(out1));
        TextOutputFormat.setOutputPath(job2, new Path(out2));

        if (!job2.waitForCompletion(true)) System.exit(1);

        System.out.println("\n=== Results ===");
        System.out.println("Q(c) Singleton terms total: " + singletonCount);
        System.out.println("Q(a) & Q(b): First two lines of " + out2 + "/part-r-00000");
    }
}
