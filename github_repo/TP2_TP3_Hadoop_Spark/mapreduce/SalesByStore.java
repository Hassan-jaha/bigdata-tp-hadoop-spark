import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Calcule le total des ventes par magasin a partir d'un fichier
 * purchases.txt de structure : date, temps, magasin, produit, cout, paiement
 *
 * Mapper : magasin -> cout
 * Reducer : magasin -> somme
 */
public class SalesByStore {

  public static class SalesMapper
       extends Mapper<Object, Text, Text, DoubleWritable> {

    private Text magasin = new Text();
    private DoubleWritable cout = new DoubleWritable();

    public void map(Object key, Text value, Context context
                    ) throws IOException, InterruptedException {
      String line = value.toString();
      String[] fields = line.split("\t");

      if (fields.length == 6) {
        try {
          String store = fields[2];
          double price = Double.parseDouble(fields[4]);
          magasin.set(store);
          cout.set(price);
          context.write(magasin, cout);
        } catch (NumberFormatException e) {
          // ligne invalide, on l'ignore
        }
      }
    }
  }

  public static class SalesReducer
       extends Reducer<Text, DoubleWritable, Text, DoubleWritable> {

    private DoubleWritable result = new DoubleWritable();

    public void reduce(Text key, Iterable<DoubleWritable> values,
                        Context context
                        ) throws IOException, InterruptedException {
      double sum = 0.0;
      for (DoubleWritable val : values) {
        sum += val.get();
      }
      result.set(sum);
      context.write(key, result);
    }
  }

  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    Job job = Job.getInstance(conf, "sales by store");
    job.setJarByClass(SalesByStore.class);
    job.setMapperClass(SalesMapper.class);
    job.setReducerClass(SalesReducer.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(DoubleWritable.class);
    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, new Path(args[1]));
    System.exit(job.waitForCompletion(true) ? 0 : 1);
  }
}
