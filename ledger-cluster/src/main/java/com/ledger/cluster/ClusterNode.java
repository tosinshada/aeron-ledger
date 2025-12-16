package com.ledger.cluster;

import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.MinMulticastFlowControlSupplier;
import io.aeron.driver.ThreadingMode;
import org.agrona.ErrorHandler;
import org.agrona.concurrent.NoOpLock;
import org.agrona.concurrent.ShutdownSignalBarrier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;

/**
 * Bootstrap class for starting a single-node Aeron Cluster with the Ledger service.
 */
public class ClusterNode {
    private static final Logger LOG = LoggerFactory.getLogger(ClusterNode.class);

    // Cluster configuration
    private static final int CLUSTER_NODE_ID = 0;
    private static final String CLUSTER_DIR = "/tmp/aeron-ledger/cluster";
    private static final String ARCHIVE_DIR = "/tmp/aeron-ledger/archive";
    private static final String AERON_DIR = "/tmp/aeron-ledger/aeron";
    
    // Network configuration for single-node
    private static final String INGRESS_CHANNEL = "aeron:udp?endpoint=localhost:9010";
    private static final String CLUSTER_MEMBERS = "0,localhost:20110,localhost:20220,localhost:20330,localhost:20440,localhost:8010";
    
    public static void main(String[] args) {
        LOG.info("Starting Aeron Cluster node for Ledger service...");
        
        // Clean up directories for fresh start (remove in production)
        cleanDirectories();
        
        final ShutdownSignalBarrier barrier = new ShutdownSignalBarrier();
        
        final ErrorHandler errorHandler = throwable -> {
            LOG.error("Cluster error", throwable);
            barrier.signal();
        };

        try (
            ClusteredMediaDriver clusteredMediaDriver = ClusteredMediaDriver.launch(
                new MediaDriver.Context()
                    .aeronDirectoryName(AERON_DIR)
                    .threadingMode(ThreadingMode.SHARED)
                    .termBufferSparseFile(true)
                    .multicastFlowControlSupplier(new MinMulticastFlowControlSupplier())
                    .errorHandler(errorHandler)
                    .dirDeleteOnStart(true),
                new Archive.Context()
                    .archiveDir(new File(ARCHIVE_DIR))
                    .controlChannel("aeron:udp?endpoint=localhost:8010")
                    .localControlChannel("aeron:ipc?term-length=64k")
                    .replicationChannel("aeron:udp?endpoint=localhost:0")
                    .recordingEventsEnabled(false)
                    .threadingMode(ArchiveThreadingMode.SHARED)
                    .errorHandler(errorHandler)
                    .deleteArchiveOnStart(true),
                new ConsensusModule.Context()
                    .clusterMemberId(CLUSTER_NODE_ID)
                    .clusterMembers(CLUSTER_MEMBERS)
                    .clusterDir(new File(CLUSTER_DIR))
                    .ingressChannel(INGRESS_CHANNEL)
                    .replicationChannel("aeron:udp?endpoint=localhost:0")
                    .errorHandler(errorHandler)
                    .deleteDirOnStart(true)
            );
            ClusteredServiceContainer container = ClusteredServiceContainer.launch(
                new ClusteredServiceContainer.Context()
                    .aeronDirectoryName(AERON_DIR)
                    .archiveContext(new AeronArchive.Context()
                        .controlRequestChannel("aeron:ipc")
                        .controlResponseChannel("aeron:ipc")
                        .lock(NoOpLock.INSTANCE))
                    .clusterDir(new File(CLUSTER_DIR))
                    .clusteredService(new LedgerClusteredService())
                    .errorHandler(errorHandler)
            )
        ) {
            LOG.info("Cluster node started successfully!");
            LOG.info("Ingress endpoint: localhost:9010");
            LOG.info("Press Ctrl+C to shutdown...");
            
            barrier.await();
            
            LOG.info("Shutting down cluster node...");
        }
        
        LOG.info("Cluster node shutdown complete.");
    }

    private static void cleanDirectories() {
        deleteDirectory(new File(CLUSTER_DIR));
        deleteDirectory(new File(ARCHIVE_DIR));
        deleteDirectory(new File(AERON_DIR));
    }

    private static void deleteDirectory(File directory) {
        if (directory.exists()) {
            File[] files = directory.listFiles();
            if (files != null) {
                for (File file : files) {
                    if (file.isDirectory()) {
                        deleteDirectory(file);
                    } else {
                        file.delete();
                    }
                }
            }
            directory.delete();
        }
    }
}
