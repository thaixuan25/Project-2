# Số liệu giai đoạn 3 (01/12/2026)

Giờ địa phương (UTC+7). Tải nền: k6 `loadtest/podinfo.js`, 20 req/s từ VPS. Ngưỡng phân tích: tỷ lệ 5xx ≤ 0,05, p95 ≤ 0,5 s; `initialDelay: 60s`, `interval: 30s`, `failureLimit: 1`.

## Thời gian phát hiện bản lỗi (bước 24, 25, 26)

Thời gian phát hiện = từ lúc pod canary sẵn sàng tới lúc Rollout abort. AnalysisRun Failed và abort cùng một giây ở mọi lần.

| Bản | Lần | Pod canary sẵn sàng | Lần đo Failed đầu | AnalysisRun Failed / abort | Thời gian phát hiện (giây) | Giá trị đo được |
| --- | --- | --- | --- | --- | --- | --- |
| A, lỗi 5xx | 1 | 14:32:50 | 14:33:39 | 14:34:09 | 79 | 5xx `0.072`, `0.101` |
| A, lỗi 5xx | 2 | 14:38:26 | 14:39:20 | 14:39:50 | 84 | 5xx `0.103`, `0.117` |
| B, chậm | 1 | 14:41:01 | 14:41:54 | 14:42:24 | 83 | p95 `0.957`, `0.959` (5xx `0`) |
| B, chậm | 2 | 14:43:24 | 14:44:17 | 14:44:47 | 83 | p95 `0.958`, `0.960` (5xx `0`) |
| C, lỗi qua CI | 1 | 14:48:33 | 14:49:08 | 14:49:38 | 65 | 5xx `0.193`, `0.140` |
| A, qua TraefikService | 1 | 15:16:14 | 15:17:08 | 15:17:38 | 84 | 5xx `0.092`, `0.116` |

- A, B: commit đổi `env` trong `k8s/02-rollout.yaml`, push, Argo CD đồng bộ sau 3-4 giây (refresh tay), khôi phục bằng `git revert`.
- C: commit `7a590c3` "Toi uu xu ly request" (đổi mặc định `random-error` thành `true`) lúc **14:45:11**; CI cả 3 job xanh lúc 14:47:32; bị chặn lúc 14:49:38. **Từ commit tới lúc bị chặn: 4 phút 27 giây.** Ở lần C, AnalysisRun bắt đầu 25 giây trước khi pod sẵn sàng (thời gian kéo image mới), nên thời gian phát hiện tính từ lúc pod sẵn sàng ngắn hơn A/B.
- Xử lý C theo mục 25.3: revert commit bot `14db981` (Rollout `Healthy` 14:49:58), revert commit lỗi trong fork (`c73325b`), bản sửa chạy trọn canary tới 100% lúc 15:01:14.
- Lần A qua TraefikService: sau abort, trọng số về `podinfo-stable=100`, `podinfo-canary=0`.

## Bản tốt chạy trọn canary (bước 23, 25, 26)

| Bản | Image | Canary bắt đầu | Lên 100% | Tổng | Số lần đo đạt |
| --- | --- | --- | --- | --- | --- |
| 6.15.0-doan2.7 | sha-3ba0f4e | 14:04:25 | 14:13:23 | 8 phút 58 giây | 17/17 mỗi chỉ số |
| 6.15.0-doan2.7 (commit sửa message) | sha-a45f79d | 14:20:23 | 14:29:21 | 8 phút 58 giây | đạt hết |
| Bản đã sửa của C | sha-c73325b | 14:52:06 | 15:01:14 | 9 phút 8 giây | đạt hết |
| 6.15.0-doan2.8 (qua TraefikService) | sha-6969ecd | 15:06:09 | 15:15:20 | 9 phút 11 giây | đạt hết |

Bản doan2.8 ở bước 20%: TraefikService `podinfo-stable=80`, `podinfo-canary=20`; 6 pod (5 stable + 1 canary); 3 lượt 50 request `/version` đều ra 39 bản cũ / 11 bản mới.

## File k6

`k6-<tên>.json` (`--summary-export`). Mỗi lần thử mới dừng k6 của lần trước, nên thời lượng các file không bằng nhau; dùng tỷ lệ, không so số request tuyệt đối.
