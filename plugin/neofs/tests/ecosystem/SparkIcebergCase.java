import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.SparkSession;

/** Each invocation is a new Spark driver with no prior catalog, Hadoop or Iceberg cache. */
public final class SparkIcebergCase {
    private static final int BATCH = 1024;

    private static void insert(SparkSession spark, String table, int first) {
        spark.sql("INSERT INTO " + table + " SELECT id, id * 7 + 1 FROM range("
                + first + "," + (first + BATCH) + ",1,2)").collect();
    }

    private static void verify(SparkSession spark, String table, int batches) {
        var ids = new java.util.BitSet();
        for (var row : spark.sql("SELECT id, payload FROM " + table).collectAsList()) {
            int id = Math.toIntExact(row.getLong(0));
            Harness.check(id >= 0 && id < BATCH * batches && !ids.get(id) && row.getLong(1) == 7L * id + 1,
                    "duplicate or corrupt Iceberg row " + row);
            ids.set(id);
        }
        Harness.check(ids.cardinality() == BATCH * batches, "missing Iceberg rows " + ids.cardinality());
        var snapshots = spark.sql("SELECT snapshot_id,parent_id FROM " + table + ".snapshots").collectAsList();
        Harness.check(snapshots.size() == batches, "unexpected Iceberg commits " + snapshots);
        var seed = snapshots.stream().filter(r -> r.isNullAt(1)).findFirst().orElseThrow().getLong(0);
        if (batches == 2) {
            Harness.check(snapshots.stream().anyMatch(r -> !r.isNullAt(1) && r.getLong(1) == seed),
                    "not descended from the seed snapshot");
            var old = spark.sql("SELECT count(*),max(id) FROM " + table + " VERSION AS OF " + seed).head();
            Harness.check(old.getLong(0) == BATCH && old.getLong(1) == BATCH - 1, "old snapshot changed");
        }
        System.out.println("Spark verified " + table + " snapshots=" + batches + " rows=" + ids.cardinality());
    }

    public static void main(String[] args) throws Exception {
        var conf = new Configuration();
        var root = CommitProbe.root("spark-iceberg", args, conf);
        var mode = args[1];
        var cut = args[2];
        // One catalog per cut also lets the final independent reader reopen all warehouses.
        var builder = SparkSession.builder().master("local[2]").appName("neofs-iceberg-publication")
                .config("spark.ui.enabled", false).config("spark.driver.host", "127.0.0.1")
                .config("spark.sql.shuffle.partitions", 2).config("spark.sql.adaptive.enabled", false);
        for (String name : CommitProbe.CUTS) {
            String key = "spark.sql.catalog.lake_" + name;
            builder.config(key, "org.apache.iceberg.spark.SparkCatalog")
                    .config(key + ".type", "hadoop").config(key + ".cache-enabled", false)
                    .config(key + ".warehouse", new Path(root, name).toString());
        }
        try (var spark = builder.getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            String table = "lake_" + cut + ".db.events";
            switch (mode) {
                case "start" -> {
                    spark.sql("CREATE NAMESPACE lake_" + cut + ".db");
                    spark.sql("CREATE TABLE " + table + " (id BIGINT, payload BIGINT) USING iceberg");
                    insert(spark, table, 0);
                    CommitProbe.arm(cut, ".*/metadata/v[0-9]+[.]metadata[.]json");
                    insert(spark, table, BATCH);
                    Harness.check(cut.equals("live") || cut.equals("lost"), "missed Iceberg publication");
                    verify(spark, table, 2);
                }
                case "recover" -> {
                    // Never retry an append blindly. The harness owns a single known
                    // batch. Reconcile its exact rows and snapshot ancestry first.
                    CommitProbe.publication(cut, conf, cut.equals("after"));
                    if (cut.equals("before")) {
                        verify(spark, table, 1);
                        insert(spark, table, BATCH);
                    }
                    verify(spark, table, 2);
                }
                case "verify" -> {
                    for (String name : CommitProbe.CUTS) {
                        // A replay before publication creates new metadata. Otherwise
                        // the acknowledged inode must survive restart.
                        if (!name.equals("before")) CommitProbe.publication(name, conf, true);
                        verify(spark, "lake_" + name + ".db.events", 2);
                    }
                    System.out.println("PASS spark-iceberg");
                }
                default -> throw new IllegalArgumentException(mode);
            }
        }
    }
}
