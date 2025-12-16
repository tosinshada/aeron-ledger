import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';
import { randomIntBetween } from 'https://jslib.k6.io/k6-utils/1.2.0/index.js';
import { config } from './config.js';

// Custom metrics
const transactionsPosted = new Counter('transactions_posted');
const transactionsFailed = new Counter('transactions_failed');
const transactionDuration = new Trend('transaction_duration', true);
const successRate = new Rate('transaction_success_rate');

// Select scenario from environment variable
const selectedScenario = __ENV.SCENARIO || 'smoke';

export const options = {
  scenarios: {
    default: config.scenarios[selectedScenario] || config.scenarios.smoke,
  },
  thresholds: config.thresholds,
};

/**
 * Setup function - runs once before the test.
 * Creates the two hot accounts if they don't already exist.
 */
export function setup() {
  console.log(`Setting up hot accounts for load test...`);
  console.log(`Base URL: ${config.baseUrl}`);

  const accounts = [
    {
      id: config.accounts.hotAccountA,
      name: 'Hot Account A',
      type: 'ASSET',
    },
    {
      id: config.accounts.hotAccountB,
      name: 'Hot Account B',
      type: 'ASSET',
    },
  ];

  const createdAccounts = [];

  for (const account of accounts) {
    const response = http.post(
      `${config.baseUrl}/api/accounts`,
      JSON.stringify(account),
      {
        headers: { 'Content-Type': 'application/json' },
      }
    );

    if (response.status === 201) {
      console.log(`Created account: ${account.id}`);
      createdAccounts.push(account);
    } else if (response.status === 400 && response.body.includes('already exists')) {
      console.log(`Account already exists: ${account.id}`);
      createdAccounts.push(account);
    } else {
      console.error(`Failed to create account ${account.id}: ${response.status} ${response.body}`);
    }
  }

  // Seed initial balance to Hot Account A by posting a transaction from equity
  const seedAccountId = '837fa910-3970-4d32-9cfe-170cb2296310';
  
  // Create seed equity account
  http.post(
    `${config.baseUrl}/api/accounts`,
    JSON.stringify({
      id: seedAccountId,
      name: 'Seed Equity',
      type: 'EQUITY',
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );

  // Seed Hot Account A with initial balance (1 billion cents = 10 million dollars)
  const seedAmount = 1_000_000_000;
  const seedTransaction = {
    id: `seed-tx-${Date.now()}`,
    description: 'Initial balance seed for load testing',
    entries: [
      { accountId: config.accounts.hotAccountA, debitAmount: seedAmount, creditAmount: 0 },
      { accountId: seedAccountId, debitAmount: 0, creditAmount: seedAmount },
    ],
  };

  const seedResponse = http.post(
    `${config.baseUrl}/api/transactions`,
    JSON.stringify(seedTransaction),
    { headers: { 'Content-Type': 'application/json' } }
  );

  if (seedResponse.status === 201) {
    console.log(`Seeded Hot Account A with ${seedAmount / 100} dollars`);
  } else {
    console.log(`Seed transaction response: ${seedResponse.status} - may already be seeded`);
  }

  return { accounts: createdAccounts };
}

/**
 * Main test function - runs by each VU.
 * Posts transactions between the two hot accounts.
 */
export default function (data) {
  // Randomly pick transfer direction (A->B or B->A)
  const direction = randomIntBetween(0, 1);
  const fromAccount = direction === 0 ? config.accounts.hotAccountA : config.accounts.hotAccountB;
  const toAccount = direction === 0 ? config.accounts.hotAccountB : config.accounts.hotAccountA;

  // Generate unique transaction ID
  const transactionId = `tx-${__VU}-${__ITER}-${Date.now()}`;
  
  // Random amount between 1 and configured amount (in cents)
  const amount = randomIntBetween(1, config.transactionAmount);

  const payload = {
    id: transactionId,
    description: `Load test transfer VU:${__VU} Iter:${__ITER}`,
    entries: [
      { accountId: fromAccount, debitAmount: 0, creditAmount: amount },
      { accountId: toAccount, debitAmount: amount, creditAmount: 0 },
    ],
  };

  const startTime = Date.now();

  const response = http.post(
    `${config.baseUrl}/api/transactions`,
    JSON.stringify(payload),
    {
      headers: { 'Content-Type': 'application/json' },
      tags: { name: 'PostTransaction' },
    }
  );

  const duration = Date.now() - startTime;
  transactionDuration.add(duration);

  const success = check(response, {
    'transaction posted successfully': (r) => r.status === 201,
    'response has success true': (r) => {
      try {
        return JSON.parse(r.body).success === true;
      } catch {
        return false;
      }
    },
  });

  if (success) {
    transactionsPosted.add(1);
    successRate.add(1);
  } else {
    transactionsFailed.add(1);
    successRate.add(0);
    
    if (__ITER < 5) {
      // Only log first few failures to avoid log spam
      console.error(`Transaction failed: ${response.status} - ${response.body}`);
    }
  }

  // Small think time to simulate realistic usage
  sleep(randomIntBetween(10, 50) / 1000); // 10-50ms
}

/**
 * Teardown function - runs once after the test.
 */
export function teardown(data) {
  console.log('Load test completed.');
  console.log(`Hot Account A: ${config.accounts.hotAccountA}`);
  console.log(`Hot Account B: ${config.accounts.hotAccountB}`);
  console.log('You can query account balances via:');
  console.log(`  curl ${config.baseUrl}/api/accounts/${config.accounts.hotAccountA}`);
  console.log(`  curl ${config.baseUrl}/api/accounts/${config.accounts.hotAccountB}`);
}
