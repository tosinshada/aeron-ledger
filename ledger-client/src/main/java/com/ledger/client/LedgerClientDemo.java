package com.ledger.client;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Demo application showing LedgerClient usage.
 */
public class LedgerClientDemo {
    public static void main(String[] args) throws Exception {
        System.out.println("Connecting to Ledger Cluster...");
        
        try (LedgerClient client = new LedgerClient("0=localhost:9010")) {
            Thread.sleep(1000); // Allow connection to stabilize

            // Create accounts
            System.out.println("\n=== Creating Accounts ===");
            
            var cashResponse = client.createAccount(
                UUID.randomUUID().toString(), "Cash", "ASSET"
            ).get(5, TimeUnit.SECONDS);
            System.out.println(cashResponse);

            var revenueResponse = client.createAccount(
                UUID.randomUUID().toString(), "Revenue", "REVENUE"
            ).get(5, TimeUnit.SECONDS);
            System.out.println(revenueResponse);

            // For demo, we need to extract the account IDs
            // In real usage, you'd store these or use known IDs
            System.out.println("\nDemo complete. Start the cluster first with:");
            System.out.println("  ./gradlew :ledger-cluster:run");
        }
    }
}
