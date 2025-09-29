package edu.swin.assignment1;

import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Reducer for Assignment 1:
 * Sums counts for each term.
 * Also increments a counter if a term appears only once.
 */
public class SumReducer extends Reducer<Text, IntWritable, Text, IntWritable> {

    public static enum TermCounters { SINGLETON_TERMS }

    private final IntWritable result = new IntWritable();

    @Override
    protected void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {
        int sum = 0;
        for (IntWritable val : values) {
            sum += val.get();
        }

        if (sum == 1) {
            context.getCounter(TermCounters.SINGLETON_TERMS).increment(1);
        }

        result.set(sum);
        context.write(key, result);
    }
}
