import io.kytestore.neofs.NeoFileSystem;
import java.net.URI;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;

/** List one existing directory without creating or replacing files. */
public final class ListNeoFS {
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration(false);
        conf.set("fs.neofs.coordinator", args[0]);
        conf.set("fs.neofs.bind.address", args[1]);
        conf.setInt("fs.neofs.namespace.id", Integer.parseInt(args[2]));
        conf.setInt("fs.neofs.cpu.cores", Integer.parseInt(args[3]));
        conf.setInt("fs.neofs.memory.mib", Integer.parseInt(args[4]));
        try (NeoFileSystem fs = NeoFileSystem.connect(URI.create("neofs:///"), conf)) {
            System.out.println("Connected to " + fs.getUri());
            RemoteIterator<FileStatus> rows = fs.listStatusIterator(new Path(args[5]));
            while (rows.hasNext()) {
                FileStatus row = rows.next();
                System.out.println(row.getLen() + "\t" + row.getPath());
            }
        }
    }
}
