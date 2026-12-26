Preview of the Wuty-zju fork built from master, including upstream v1.11.0.

- Xiaomi 082ac1 lenses can share one CS2 connection over TCP or UDP. Use two ordinary Xiaomi URLs and add `channel=2` to the second. Either lens can open first. Remove the old `reuse` option.
- Reopening video while audio stays connected now waits for a keyframe. Viewers who stay connected keep receiving video.
- The two lenses share a speaker. Native WebRTC requests mono 40 ms Opus where supported. Delayed 20 ms input catches up gradually. RTSP bridges control their own encoding.
- Fix Opus variable-length frame sizes in HomeKit repacking and avoid writing buffered images to cancelled requests.

Container tags are `dev`, `dev-hardware` and `dev-rockchip`. This preview leaves the stable release and `latest` unchanged.
