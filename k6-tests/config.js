// K6 Load Test Configuration
export const config = {
  // Base URL for the ledger gateway
  baseUrl: __ENV.BASE_URL || 'http://localhost:8080',

  // Hot account IDs (deterministic for test reproducibility)
  accounts: {
    hotAccountA: '837fa910-3970-4d32-9cfe-170cb2296311',
    hotAccountB: '837fa910-3970-4d32-9cfe-170cb2296312',
  },

  // Transaction amount in minor units (cents)
  transactionAmount: 100,

  // Thresholds for pass/fail criteria (only for tagged transaction requests)
  thresholds: {
    'http_req_duration{name:PostTransaction}': ['p(95)<500', 'p(99)<1000'],
    'http_req_failed{name:PostTransaction}': ['rate<0.01'],
  },

  // Scenarios
  scenarios: {
    smoke: {
      executor: 'constant-vus',
      vus: 1,
      duration: '10s',
    },
    load: {
      executor: 'constant-vus',
      vus: 1000,
      duration: '20s',
    },
    stress: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '30s', target: 50 },   // Ramp up to 50 VUs
        { duration: '1m', target: 50 },    // Stay at 50 VUs
        { duration: '30s', target: 100 },  // Ramp up to 100 VUs
        { duration: '1m', target: 100 },   // Stay at 100 VUs
        { duration: '30s', target: 0 },    // Ramp down
      ],
    },
    spike: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '10s', target: 10 },   // Warm up
        { duration: '5s', target: 200 },   // Spike to 200 VUs
        { duration: '30s', target: 200 },  // Hold spike
        { duration: '10s', target: 10 },   // Scale down
        { duration: '10s', target: 0 },    // Cool down
      ],
    },
  },
};
