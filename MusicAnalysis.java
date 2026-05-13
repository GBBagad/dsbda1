package PackageDemo3;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class MusicAnalysis {

    public static class MusicMapper
            extends Mapper<Object, Text, Text, Text> {

        private Text outKey = new Text();
        private Text outValue = new Text();

        public void map(Object key,
                        Text value,
                        Context context)
                throws IOException, InterruptedException {

            try {

                String line = value.toString();

                if (line.contains("UserId"))
                    return;

                String[] parts = line.split(",");

                if (parts.length < 5)
                    return;

                String userId = parts[0].trim();

                String trackId = parts[1].trim();

                String shared = parts[2].trim();

                outKey.set(trackId);

                outValue.set(userId + "," + shared);

                context.write(outKey, outValue);

            } catch (Exception e) {

            }
        }
    }

    public static class MusicReducer
            extends Reducer<Text, Text,
                            Text, Text> {

        public void reduce(Text key,
                           Iterable<Text> values,
                           Context context)
                throws IOException, InterruptedException {

            Set<String> uniqueUsers =
                    new HashSet<String>();

            int shareCount = 0;

            for (Text val : values) {

                String[] data =
                        val.toString().split(",");

                String userId = data[0];

                int shared =
                        Integer.parseInt(data[1]);

                uniqueUsers.add(userId);

                if (shared == 1) {

                    shareCount++;
                }
            }

            context.write(key,
                    new Text("Unique Listeners = "
                            + uniqueUsers.size()
                            + "\tShared Count = "
                            + shareCount));
        }
    }

    public static void main(String[] args)
            throws Exception {

        Configuration conf = new Configuration();

        Job job = Job.getInstance(conf,
                "Music Dataset Analysis");

        job.setJarByClass(MusicAnalysis.class);

        job.setMapperClass(MusicMapper.class);
        job.setReducerClass(MusicReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job,
                new Path(args[0]));

        FileOutputFormat.setOutputPath(job,
                new Path(args[1]));

        System.exit(job.waitForCompletion(true)
                ? 0 : 1);
    }
}