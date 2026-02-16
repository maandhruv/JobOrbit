package election;

import org.apache.zookeeper.*;
import org.apache.zookeeper.data.Stat;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * ZooKeeper-based leader election using ephemeral sequential znodes.
 *
 * How it works:
 *  1. Each scheduler instance creates an ephemeral sequential znode under /election.
 *  2. The instance with the lowest sequence number is the leader.
 *  3. Non-leaders set a watch on the next-lower znode (herd-effect prevention).
 *  4. When the leader dies, its ephemeral znode disappears, and the
 *     next-in-line gets notified → becomes leader automatically.
 *
 * This prevents split-brain because ZooKeeper guarantees linearizable writes.
 */
public class LeaderElection implements Watcher {

    private static final Logger LOG = Logger.getLogger(LeaderElection.class.getName());

    private static final String ELECTION_NAMESPACE = "/election";
    private static final String CANDIDATE_PREFIX   = ELECTION_NAMESPACE + "/candidate_";

    private final ZooKeeper zk;
    private final LeaderCallback callback;
    private String currentZnodePath;

    /**
     * Callback interface for leader lifecycle events.
     */
    public interface LeaderCallback {
        /** Called when this node becomes the leader. */
        void onElectedLeader();
        /** Called when this node is no longer the leader. */
        void onRevokedLeadership();
    }

    /**
     * @param zkConnectString  e.g. "localhost:2181"
     * @param sessionTimeoutMs ZK session timeout (e.g. 5000)
     * @param callback         notified on leader changes
     */
    public LeaderElection(String zkConnectString, int sessionTimeoutMs,
                          LeaderCallback callback) throws IOException, InterruptedException {
        this.callback = callback;

        CountDownLatch connectedLatch = new CountDownLatch(1);
        this.zk = new ZooKeeper(zkConnectString, sessionTimeoutMs, event -> {
            if (event.getState() == Event.KeeperState.SyncConnected) {
                connectedLatch.countDown();
            }
        });
        connectedLatch.await();
        LOG.info("Connected to ZooKeeper at " + zkConnectString);
    }

    /**
     * Start participating in the election.
     */
    public void volunteer() throws KeeperException, InterruptedException {
        // Ensure the election namespace exists
        if (zk.exists(ELECTION_NAMESPACE, false) == null) {
            try {
                zk.create(ELECTION_NAMESPACE, new byte[0],
                        ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            } catch (KeeperException.NodeExistsException ignored) {
                // another node created it first — fine
            }
        }

        // Create our ephemeral sequential znode
        currentZnodePath = zk.create(CANDIDATE_PREFIX, new byte[0],
                ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL_SEQUENTIAL);
        LOG.info("Created election znode: " + currentZnodePath);

        electLeader();
    }

    /**
     * Determine if we are leader; if not, watch the predecessor.
     */
    private void electLeader() throws KeeperException, InterruptedException {
        List<String> children = zk.getChildren(ELECTION_NAMESPACE, false);
        Collections.sort(children);

        String myNode = currentZnodePath.substring(ELECTION_NAMESPACE.length() + 1);
        int myIndex = children.indexOf(myNode);

        if (myIndex == 0) {
            // We are the leader!
            LOG.info("*** This node is now the LEADER ***");
            callback.onElectedLeader();
        } else {
            // Watch the node just before us (prevents herd effect)
            String predecessor = children.get(myIndex - 1);
            String predecessorPath = ELECTION_NAMESPACE + "/" + predecessor;
            LOG.info("Not leader. Watching predecessor: " + predecessorPath);

            Stat stat = zk.exists(predecessorPath, this);
            if (stat == null) {
                // Predecessor already gone — re-run election
                electLeader();
            }
        }
    }

    /**
     * Called when the watched predecessor znode is deleted.
     */
    @Override
    public void process(WatchedEvent event) {
        if (event.getType() == Event.EventType.NodeDeleted) {
            try {
                electLeader();
            } catch (KeeperException | InterruptedException e) {
                LOG.log(Level.SEVERE, "Error during re-election", e);
            }
        }
    }

    /** Gracefully resign (e.g. during shutdown). */
    public void resign() {
        try {
            if (currentZnodePath != null) {
                zk.delete(currentZnodePath, -1);
                LOG.info("Resigned from election");
            }
            zk.close();
        } catch (Exception e) {
            LOG.log(Level.WARNING, "Error during resignation", e);
        }
        callback.onRevokedLeadership();
    }

    public String getCurrentZnodePath() { return currentZnodePath; }
}
