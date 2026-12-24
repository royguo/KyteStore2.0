import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.fs.Path;
import org.apache.spark.TaskContext;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;

public final class SparkCase extends Harness {
    private static final String ALGORITHM = "mapreduce.fileoutputcommitter.algorithm.version";

    public static void main(String[] args) throws Exception {
        new SparkCase().run("spark", args);
    }

    private void verify(SparkSession spark, Path output, long count) throws Exception {
        var fs = output.getFileSystem(conf);
        check(fs.exists(new Path(output, "_SUCCESS")), "missing Spark commit marker");
        check(!fs.exists(new Path(output, "_temporary")), "staging directory survived commit");
        var data = spark.read().parquet(output.toString());
        var totals = data.selectExpr("count(*)", "count(distinct id)", "min(id)", "max(id)",
                "sum(if(p = id % 4 and value = id * 7, 0, 1))").head();
        check(totals.getLong(0) == count && totals.getLong(1) == count && totals.getLong(2) == 0
              && totals.getLong(3) == count - 1 && totals.getLong(4) == 0, "incorrect Spark result " + totals);
        check(data.where("p = 2").count() == (count + 1) / 4, "partition pruning");
    }

    @Override void exercise() throws Exception {
        var output = new Path(root, "parts");
        var builder = SparkSession.builder().appName("NeoFS-test").master("local[2,2]")
                .config("spark.ui.enabled", false).config("spark.driver.host", "127.0.0.1")
                .config("spark.sql.shuffle.partitions", 4).config("spark.sql.adaptive.enabled", false)
                .config("spark.sql.warehouse.dir", new Path(root, "warehouse").toString());
        var failures = new AtomicInteger();
        try (var spark = builder.getOrCreate()) {
            // A successful job can still hide unrelated task failures behind automatic retries.
            spark.sparkContext().addSparkListener(new SparkListener() {
                @Override public void onTaskEnd(SparkListenerTaskEnd event) {
                    if (event.taskInfo().failed()) failures.incrementAndGet();
                }
            });
            spark.sparkContext().setLogLevel("WARN");
            var retries = spark.sparkContext().longAccumulator("successful retry");
            UDF1<Long, Long> transform = id -> {
                if (id == 2048) {
                    if (TaskContext.get().attemptNumber() == 0) {
                        throw new IllegalStateException("Injected failure in first Spark task attempt");
                    }
                    retries.add(1L);
                }
                return id * 7;
            };
            var value = functions.udf(transform, DataTypes.LongType);
            // V1 stages whole task directories and merges them at job commit.
            spark.conf().set(ALGORITHM, "1");
            check(spark.sessionState().newHadoopConf().getInt(ALGORITHM, 0) == 1, "expected committer v1");
            spark.range(0, 32771, 1, 8).withColumn("value", value.apply(functions.col("id")))
                    .withColumn("p", functions.expr("CAST(id % 4 AS INT)"))
                    .write().partitionBy("p").parquet(output.toString());
            check(retries.value() == 1, "Spark did not retry the injected task");
            verify(spark, output, 32771);
            // V2 publishes into each partition at task commit.
            spark.conf().set(ALGORITHM, "2");
            check(spark.sessionState().newHadoopConf().getInt(ALGORITHM, 0) == 2, "expected committer v2");
            spark.range(0, 513, 1, 3).selectExpr("id", "id * 7 AS value", "CAST(id % 4 AS INT) AS p")
                    .write().mode("overwrite").partitionBy("p").parquet(output.toString());
            verify(spark, output, 513);
            // Dynamic overwrite publishes one staged partition and preserves all other directories.
            spark.range(0, 513, 1, 2).where("id % 4 = 2")
                    .selectExpr("id", "-id - 1 AS value", "CAST(2 AS INT) AS p")
                    .write().mode("overwrite").option("partitionOverwriteMode", "dynamic")
                    .partitionBy("p").parquet(output.toString());
            var totals = spark.read().parquet(output.toString()).selectExpr("count(*)", "count(distinct id)",
                    "min(id)", "max(id)", "sum(if(p = 2, 1, 0))",
                    "sum(if(p = id % 4 and value = if(p = 2, -id - 1, id * 7), 0, 1))").head();
            check(totals.getLong(0) == 513 && totals.getLong(1) == 513 && totals.getLong(2) == 0
                  && totals.getLong(3) == 512 && totals.getLong(4) == 128 && totals.getLong(5) == 0,
                  "dynamic partition overwrite lost data " + totals);
            for (var child : output.getFileSystem(conf).listStatus(output)) {
                var name = child.getPath().getName();
                check(!name.startsWith(".spark-staging") && !name.equals("_temporary"), "orphan " + name);
            }
        }
        check(failures.get() == 1, "unexpected Spark task failures " + failures.get());
        System.out.println("Spark retried one task, validated partitioned scans after full and dynamic overwrite");
    }
}
