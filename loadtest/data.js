import http from 'k6/http';
import { Counter } from 'k6/metrics';

// Tai cho nhom thu nghiem du lieu va trang thai (/cache cua podinfo, luu trong Redis).
// Moi vong lap gui 4 request: ghi mot khoa moi, doc lai ngay, doc lai mot khoa da ghi
// truoc do, doc mot khoa mau ghi tu dau. Doc ra gia tri khac luc ghi la "du lieu sai":
// ma tra ve van la 200 nen Prometheus va phan tich canary khong nhin thay.
const BASE_URL = __ENV.BASE_URL || 'http://localhost';
const RUN = __ENV.RUN_ID || 'thu';
const SEEDS = 50;

const duLieuSai = new Counter('du_lieu_sai');
const lanDoc = new Counter('lan_doc');

export const options = {
  scenarios: {
    du_lieu: {
      executor: 'constant-arrival-rate',
      rate: Math.max(1, Math.round(Number(__ENV.RATE || 20) / 4)),
      timeUnit: '1s',
      duration: __ENV.DURATION || '60m',
      preAllocatedVUs: 20,
      maxVUs: 100,
    },
  },
  systemTags: ['status', 'method', 'name', 'expected_response', 'error_code'],
};

// Ghi khoa mau qua ban dang chay truoc khi trien khai
export function setup() {
  for (let i = 0; i < SEEDS; i++) {
    http.post(`${BASE_URL}/cache/${RUN}-seed-${i}`, `seed-${i}`, { tags: { name: 'ghi-mau' } });
  }
}

const daGhi = []; // rieng cho moi VU

function doc(key, expected, loai) {
  const res = http.get(`${BASE_URL}/cache/${key}`, { timeout: '5s', tags: { name: loai } });
  lanDoc.add(1, { loai });
  if (res.status === 200 && res.body !== expected) {
    duLieuSai.add(1, { loai });
  }
}

export default function () {
  const key = `${RUN}-k-${__VU}-${__ITER}`;
  const value = `gt-${key}`;
  const res = http.post(`${BASE_URL}/cache/${key}`, value, { timeout: '5s', tags: { name: 'ghi' } });
  if (res.status === 202) {
    daGhi.push([key, value]);
    if (daGhi.length > 300) daGhi.shift();
  }
  doc(key, value, 'doc-ngay');
  const [oldKey, oldValue] = daGhi[Math.floor(Math.random() * daGhi.length)] || [key, value];
  doc(oldKey, oldValue, 'doc-lai');
  const i = Math.floor(Math.random() * SEEDS);
  doc(`${RUN}-seed-${i}`, `seed-${i}`, 'doc-mau');
}

export function handleSummary(data) {
  const m = data.metrics;
  const sai = m.du_lieu_sai ? m.du_lieu_sai.values.count : 0;
  const out = { stdout: `k6: ${m.http_reqs.values.count} request, ${m.http_req_failed.values.passes} request loi, ${sai} lan doc ra du lieu sai\n` };
  if (__ENV.SUMMARY) out[__ENV.SUMMARY] = JSON.stringify(data, null, 2);
  return out;
}
