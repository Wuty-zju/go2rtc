# Xiaomi Mi Home

[`new in v1.9.13`](https://github.com/AlexxIT/go2rtc/releases/tag/v1.9.13)

This source allows you to view cameras from the [Xiaomi Mi Home](https://home.mi.com/) ecosystem.

Since 2020, Xiaomi has introduced a unified protocol for cameras called `miss`. I think it means **Mi Secure Streaming**. Until this point, the camera protocols were in chaos. Almost every model had different authorization, encryption, command lists, and media packet formats.

go2rtc supports two formats: `xiaomi/miss` and `xiaomi/legacy`.
And multiple P2P protocols: `cs2+udp`, `cs2+tcp`, several versions of `tutk+udp`.

Almost all cameras in the `xiaomi/miss` format and the `cs2` protocol work well.
Older `xiaomi/legacy` format cameras may have support issues.
The `tutk` protocol is the worst thing that's ever happened to the P2P world. It works terribly.

**Important:**

1. **Not all cameras are supported**. The list of supported cameras is collected in [this file](DEVICES.md).
2. Each time you connect to the camera, you need Internet access to obtain encryption keys.
3. Connection to the camera is local only: the camera and go2rtc server must be on the same local network, and the firewall must allow incoming connections to go2rtc.

**Features:**

- Multiple Xiaomi accounts supported
- Cameras from multiple regions are supported for a single account
- Two-way audio is supported
- Cameras with multiple lenses are supported

## Setup

1. Go to go2rtc WebUI > Add > Xiaomi > Login with username and password
2. Receive verification code by email or phone if required.
3. Complete the captcha if required.
4. If everything is OK, your account will be added, and you can load cameras from it.

**Example**

```yaml
xiaomi:
  1234567890: V1:***

streams:
  xiaomi1: xiaomi://1234567890:cn@192.168.1.123?did=9876543210&model=isa.camera.hlc7
```

## Configuration

Quality in the `miss` protocol is specified by a number from 0 to 5. Usually 0 means auto, 1 - sd, 2 - hd.
Go2rtc by default sets quality to 2. But some new cameras have HD quality at number 3.
Old cameras may have broken codec settings at number 3, so this number should not be set for all cameras.

You can change camera quality: `subtype=hd/sd/auto/0-5`.

```yaml
streams:
  xiaomi1: xiaomi://***&subtype=sd
```

Battery cameras that connect through a hub (e.g. `mxiang.camera.mwc11` cameras with the `mxiang.camera.mwc10` hub) have no IP of their own. Use the hub's IP, DID and model, and select the camera with `subdid=<camera DID>`:

```yaml
streams:
  xiaomi1: xiaomi://<userid>:<region>@<hub-ip>?did=<hub-did>&model=<hub-model>&subdid=<cam-did>
```

These cameras sleep most of the time; the hub wakes them on request, so the first frame can take a few seconds.

## Two-way audio

MISS starts the speaker when it receives audio and releases it after one
second of inactivity. Both lenses share the speaker. One can talk at a
time while video and microphone streaming continue.

For the native WebRTC page, the shared 082ac1 speaker requests mono Opus
with a 16 kHz playback limit, a 16 kb/s average bitrate limit and 40 ms
packets. The browser chooses the actual encoding. RTSP bridges negotiate
their own audio settings.

## Dual cameras

Use the usual Xiaomi URL and add `channel=2` for the second lens.
On a cloud-authorized `xiaomi.camera.082ac1`, either lens can start first.
Both share one CS2 connection, over TCP or UDP, when the camera, audio
settings and transport match. You can omit `transport` on both URLs to
use the negotiated protocol.

```yaml
streams:
  dome: xiaomi://USER:cn@CAMERA?did=DID&model=xiaomi.camera.082ac1&subtype=3
  bullet: xiaomi://USER:cn@CAMERA?did=DID&model=xiaomi.camera.082ac1&subtype=3&channel=2
```

When migrating from the fork's named `reuse` option, copy any inherited audio,
quality, transport and packet-time settings to the second URL and remove
`reuse`. Replace a previous `channel=all` stream with the two URLs above.
Each lens can select its own packet time.

## Native Opus packet time

For MISS cameras whose Opus packets contain 20ms coded frames, `ptime=20`
extracts those frames into separate packets without transcoding:

```yaml
streams:
  camera: xiaomi://USER:cn@CAMERA?did=DID&model=MODEL&ptime=20
```

The RTP clock remains 48000Hz. This does not change the encoded bitrate, repair
device clock drift, convert Opus to AAC, or guarantee HomeKit compatibility.
The default path and speaker input are unchanged. Disabled audio, non-Opus and
single 40/60ms coded frames are unsupported. Incompatible initial audio fails
the probe. Malformed packets during playback are dropped with a gap estimated
from the last valid packet duration, without reconnecting the device.

When ordered source sequence numbers show a missing packet, the missing interval
is estimated from the preceding packet duration. Packetization changes inside a
lost interval, device timestamp drift and reconnect time origins remain outside
this option's guarantees.
