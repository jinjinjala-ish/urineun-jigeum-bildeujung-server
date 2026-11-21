
import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const PRODUCT_ID = 243;

const CASES = {
  A: `/api/v1/reviews/products/${PRODUCT_ID}`,
  B: `/api/v1/reviews/products/${PRODUCT_ID}?species=DOG&ageMin=1&ageMax=5`,
  C: `/api/v1/reviews/products/${PRODUCT_ID}?species=DOG&ageMin=1&ageMax=5&sort=RATING_HIGH`,
};
const CASE = __ENV.CASE || 'A';
const MODE = __ENV.MODE || 'load';

const LOAD = {
  vus: 20,
  duration: '60s',
};

const STRESS = {
  stages: [
    { duration: '30s', target: 20 },
    { duration: '30s', target: 50 },
    { duration: '30s', target: 100 },
    { duration: '30s', target: 0 },
  ],
};

export const options = {
  ...(MODE === 'stress' ? STRESS : LOAD),
  thresholds: {
    http_req_failed: ['rate<0.01'],
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'max'],
};

export default function () {
  const res = http.get(BASE_URL + CASES[CASE]);
  check(res, { 'status 200': (r) => r.status === 200 });
}
