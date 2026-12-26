Preview of the Wuty-zju fork built from master, including upstream v1.11.0.

- Xiaomi 082ac1 lenses can share one CS2 connection over TCP or UDP. Use two ordinary Xiaomi URLs and add `channel=2` to the second. Either lens can open first. Remove the old `reuse` option.
- Each RTSP viewer waits for its first video keyframe without interrupting other viewers.
- Both lenses share one speaker. The native WebRTC page requests mono Opus in 40 ms packets. RTSP bridges control their own encoding.
- Keep Opus sequence numbers continuous across speaker handoffs on the same 082ac1 connection.
- Encode variable-length Opus frame sizes correctly when repacking audio for HomeKit.

Container tags are `dev`, `dev-hardware` and `dev-rockchip`. This preview leaves the stable release and `latest` unchanged.
