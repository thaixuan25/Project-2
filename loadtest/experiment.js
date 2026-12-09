import http from 'k6/http';

// Tai cho thu nghiem giai doan 4. Script run_experiment.py goi file nay voi:
//   BASE_URL  dia chi ung dung (canary: http://IP, rolling: http://IP/rolling)
//   RATE      so request moi giay, mac dinh 20
//   PROFILE   deu (giu nguyen RATE) hoac tang (tu RATE len 5 x RATE roi ha xuong)
//   SUMMARY   duong dan file JSON tom tat
//   AB_PCT    % request gan header X-Nhom: B (chi kich ban A/B cua nhom 5), mac dinh 0
// Khong dat thresholds: lan chay nao cung phai giu du lieu, ke ca khi loi nhieu.
const BASE_URL = __ENV.BASE_URL || 'http://localhost';
const RATE = Number(__ENV.RATE || 20);
const AB_PCT = Number(__ENV.AB_PCT || 0);

const deu = {
  executor: 'constant-arrival-rate',
  rate: RATE,
  timeUnit: '1s',
  duration: __ENV.DURATION || '60m',
  preAllocatedVUs: 20,
  maxVUs: 100,
};

// Tai tang: 2 phut o muc nen, 2 phut tang len 5 lan, giu 5 phut, 1 phut ha ve muc nen
const tang = {
  executor: 'ramping-arrival-rate',
  startRate: RATE,
  timeUnit: '1s',
  preAllocatedVUs: 50,
  maxVUs: 300,
  stages: [
    { target: RATE, duration: '2m' },
    { target: RATE * 5, duration: '2m' },
    { target: RATE * 5, duration: '5m' },
    { target: RATE, duration: '1m' },
    { target: RATE, duration: '50m' },
  ],
};

export const options = {
  discardResponseBodies: true,
  scenarios: { tai: __ENV.PROFILE === 'tang' ? tang : deu },
  // Chi giu cac nhan can cho phan tich, file CSV nho hon nhieu
  systemTags: ['status', 'method', 'name', 'expected_response', 'error_code'],
};

export default function () {
  // A/B: mot phan request mang header nhom B; nhan name khac de tach rieng khi tong hop
  if (AB_PCT > 0 && Math.random() * 100 < AB_PCT) {
    http.get(`${BASE_URL}/`, { timeout: '5s', headers: { 'X-Nhom': 'B' }, tags: { name: 'root-b' } });
    return;
  }
  http.get(`${BASE_URL}/`, { timeout: '5s', tags: { name: 'root' } });
}

export function handleSummary(data) {
  const reqs = data.metrics.http_reqs.values.count;
  const failed = data.metrics.http_req_failed.values.passes;
  const out = { stdout: `k6: ${reqs} request, ${failed} request loi\n` };
  if (__ENV.SUMMARY) out[__ENV.SUMMARY] = JSON.stringify(data, null, 2);
  return out;
}
