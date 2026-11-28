import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const TOKEN = __ENV.TOKEN;
const MODE = __ENV.MODE || 'load';
const DURATION = __ENV.DURATION || '60s';

const LOAD = { vus: 20, duration: DURATION };
const STRESS = { stages: [
  { duration: '30s', target: 20 }, { duration: '30s', target: 50 },
  { duration: '30s', target: 100 }, { duration: '30s', target: 0 } ] };

export const options = {
  ...(MODE === 'stress' ? STRESS : LOAD),
  thresholds: { http_req_failed: ['rate<0.01'] },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'max'],
};

export function setup() {
  if (!TOKEN) {
    throw new Error('TOKEN is required: k6 run -e TOKEN=$TOKEN ...');
  }
}

export default function () {
  const res = http.get(`${BASE_URL}/api/v1/members/me`, {
    headers: { Authorization: `Bearer ${TOKEN}` },
  });
  check(res, { 'status 200': (r) => r.status === 200 });
}
