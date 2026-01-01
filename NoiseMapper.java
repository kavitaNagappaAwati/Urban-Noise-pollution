import org.apache.hadoop.io.FloatWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;

public class NoiseMapper extends Mapper<LongWritable, Text, Text, FloatWritable> {

    private final SimpleDateFormat inputFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");
    private final SimpleDateFormat hourFormat = new SimpleDateFormat("yyyy-MM-dd HH:00");

    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();

        if (line.startsWith("time")) return; // Skip header

        String[] fields = line.split(",", -1);
        if (fields.length <= 60) return;

        try {
            String timeStr = fields[0].split("\\+")[0].trim();
            String noiseStr = fields[60].trim();

            if (!timeStr.isEmpty() && !noiseStr.isEmpty()) {
                Date parsedDate = inputFormat.parse(timeStr);
                String hourKey = hourFormat.format(parsedDate);

                float noiseValue = Float.parseFloat(noiseStr);
                context.write(new Text(hourKey), new FloatWritable(noiseValue));
            }
        } catch (Exception e) {
            // Skip malformed lines
        }
    }
}