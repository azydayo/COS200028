package edu.swin.assignment1;

import java.io.IOException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class FilterCountMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable ONE = new IntWritable(1);
    private final Text wordOut = new Text();

    // Pattern to find words (letters only)
    private static final Pattern TOKEN_PATTERN = Pattern.compile("[A-Za-z]+");

    // Assignment-specific filter
    private static final Pattern FILTER_PATTERN = Pattern.compile("^[ACGWY][a-z]+$");

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();
        Matcher matcher = TOKEN_PATTERN.matcher(line);

        while (matcher.find()) {
            String token = matcher.group();
            if (FILTER_PATTERN.matcher(token).matches()) {
                wordOut.set(token);
                context.write(wordOut, ONE);
            }
        }
    }
}
