package edu.swin.assignment1;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.WritableComparator;
public class CountDescComparator extends WritableComparator {
    protected CountDescComparator() {
        super(IntWritable.class, true);
    }

    @Override
    public int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2) {
        return -super.compare(b1, s1, l1, b2, s2, l2); // reverse order
    }

    @Override
    public int compare(Object a, Object b) {
        return -super.compare(a, b); // reverse order
    }
}
