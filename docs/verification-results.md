# Kết quả xác minh

Giá trị chuẩn được lấy trực tiếp từ các JSON trong `docs/evidence/`; script không hardcode PASS. Danh sách phiên bản, compose/Logstash, health, closure và hash artefact được lưu cạnh đó. Không ghi nhận production benchmark 10,000 events/s. Không gọi slow TCP receiver là Logstash.

Kiểm tra chấp nhận:

- [ ] Build Maven hiện tại thành công với Java 21.
- [ ] Baseline native TCP chạy độc lập; không gắn outer wrapper.
- [ ] Controlled B chạy explicit `neverBlock=false`; queue/ring hữu hạn, append timeout hữu hạn.
- [ ] Final XML root dùng outer appender duy nhất cho TCP; no direct duplicate reference.
- [ ] Trong congestion, request/health sample, outer metrics và queue warning/callback được ghi thật.
- [ ] Within-capacity run 40/40 receiver và real Logstash/Elasticsearch run 40/40 (query thật).
- [ ] Saturation accounting báo missing/duplicates và drop evidence riêng.
- [ ] Appender shutdown/drain được đo với bounded wait.
- [ ] Compose services chỉ thuộc project assignment; không global cleanup.
- [ ] 14 screenshots thật, OCR/readability check và SHA-256.
- [ ] Main/commit identity/message, public remote và Release 34 assets được kiểm tra thật.

Các checkbox được cập nhật chỉ sau lượt chạy chuẩn cuối; thất bại/giới hạn không bị biến thành PASS. Một `eventSent` callback không là Logstash ACK; outer queue capacity/remain không là inner ring occupancy.

## Cgroup/guardrail finding

Current rootless daemon uses systemd+cgroup v2; the user manager delegates only `pids`. Compose enforces `pids_limit=256`, verified against each container’s actual `pids.max`; CPU/memory hard quotas are unavailable. The exercise also uses a userspace guard (3 GiB host available floor, 3 GiB measured assignment RSS ceiling, 6-core tripwire, 420-second deadline), JVM settings and finite requests. This is **not equivalent** to kernel-enforced CPU/memory quotas. See `docs/research-notes.md` for exact admin override path and manual-only activation/rollback.
