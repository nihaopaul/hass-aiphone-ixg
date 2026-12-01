# Aiphone IXG for Home Assistant

Native Home Assistant integration for the **Aiphone IXG** multi-tenant intercom
system (IXG-2C7, IXG-MK, IXG-DM7, IXGW-GW/TGW). It connects directly to the
Aiphone cloud MQTT endpoint with the client certificate from a registered IXG
app slot — **no phone app and no HA MQTT broker required**.

This is an independent, unofficial project. It is not affiliated with Aiphone.

## Features

- Doorbell binary sensor (`ringing` / `idle` / `answered`)
- Last caller / doorbell state sensors
- Door-release / access sensor, plus HA bus events
- Momentary `lock` entity for door release (MID `26021`)
- Entrance `camera` / last-snapshot `image` from a receive-only WebRTC capture
- Last recording sensor (MP4 path)
- Monitor / Answer buttons
- Optional **Auto answer** and **Auto unlock** switches (one-shot door release per ring)
- Direct AWS IoT MQTT: mTLS, ALPN `x-amzn-mqtt-ca`, QoS 1

## Requirements

- Home Assistant 2024.3 or newer
- An IXG app slot registered by the IXG bridge (`.state/credentials.json`)
- Outbound HTTPS 443 to `api-ixg3-r*.ixg.aiphone-app.net` and MQTT 8883 to the
  AWS IoT endpoint in the credentials
- The IXG gateway must be online and the app slot must not be deregistered

## Install

### HACS (custom repository)

1. HACS → Integrations → ⋮ → **Custom repositories**
2. Add `https://github.com/nihaopaul/hass-aiphone-ixg` as an **Integration**
3. Install **Aiphone IXG**, restart Home Assistant

### Manual

Copy `custom_components/aiphone_ixg` into your HA `config/custom_components/`
directory, then restart Home Assistant.

## Configure

1. In the IXG bridge project, make sure the slot is registered and the room list
   is current:
   ```bash
   npm run refresh-room
   ```
2. Copy the contents of `.state/credentials.json`.
3. In Home Assistant: **Settings → Devices & Services → Add Integration →
   Aiphone IXG**.
4. Paste the entire credentials JSON and submit.

The integration stores the client certificate and private key in the HA config
entry. Treat your HA backup as sensitive.

> If the Node bridge is still running, stop it before enabling this integration:
> both use the same IXG MQTT client ID, and AWS IoT allows only one connection
> per client ID.

## Entities

| Entity | Purpose |
|---|---|
| `binary_sensor.…_doorbell` | Doorbell ringing |
| `sensor.…_doorbell_state` | `idle` / `ringing` / `answered` |
| `sensor.…_last_caller` | Last `DSP` display text |
| `sensor.…_last_door_release` | Timestamp + door/user/cert attributes |
| `sensor.…_last_recording` | Newest MP4 path and size |
| `lock.…_door` | Momentary door release |
| `camera.…_entrance` | Live frame during a ring; latest recording otherwise |
| `image.…_last_snapshot` | First frame of the last recording |
| `button.…_monitor` | Active monitor capture (the station can take up to ~45 s to send its `30021` media offer) |
| `button.…_answer` | Answer the ringing call |
| `button.…_fetch_last_recording` | Download the latest cloud recording |
| `switch.…_auto_answer` | Answer each door ring automatically |
| `switch.…_auto_unlock` | Release the door once per ring (no lock command) |

## Auto answer and unlock

Two opt-in switches control what happens when this unit rings:

- **Auto answer** sends `24000` after a short delay so the call is accepted.
- **Auto unlock** waits for the call to be **answered** (the gateway rejects `26021` with `RSLT=2` on a ringing call), then sends the door release **exactly once per ring, 2 s after the ring**. If nobody answers before the 45 s ring timeout, it sends nothing. It does not send a lock command afterwards; the relay's own auto-relock is the only lock behaviour.

Both are off by default and restored after a Home Assistant restart. Their delays and the unlock time window are in **Settings → Devices & Services → Aiphone IXG → Configure**:

- Auto answer delay (default 1 s)
- Auto unlock delay (default 2 s, measured from the ring)
- Wait for the call to be answered (default on; disable only if your gateway accepts unlocks on a ringing call)
- Unlock window start/end (default 00:00–23:59, local time)

Auto unlock works independently of auto answer. Outside the window it is skipped, and it is also skipped if the call has already ended. This is useful for letting a visitor in without exposing the release all day, but treat it as a security-sensitive automation.

The release is sent as a single `26021` with `PROPID`, `CLIID`, the ring's `CID`, and `BODY.KEYNO: 1`, matching the official app byte-for-byte. No lock command follows. The gateway's `27021` reply is logged and exposed as the `last_unlock_reply` attribute on the door lock entity, so you can confirm a release even though auto unlock never moves the lock entity itself.

## Cloud recordings

The integration can download the cloud’s **video-only recording** of a call even when another phone app answered and took the live video slot.

- **Automatic:** on `24003`/`24004` (call ended/cancelled), or when an unanswered ring hits the 45 s local timeout, the coordinator waits 8 s and fetches the call’s RECID via `23041 → 30011 → 31011 → 30012`. It retries up to three times. The saved `cloud-<time>-<recid>.mp4` becomes the newest recording, so the camera/image/sensor update automatically.
- **Manual:** `button.…_fetch_last_recording` or the service:

```yaml
service: aiphone_ixg.fetch_recording
data:
  rec_id: "3020-7e6d26f8f661af15-20261118182206418444"  # optional
```

Without `rec_id` it uses the most recent call CID. Clips are 640×480 H.264, video-only, around 10 s (the playback stream can occasionally end early).

The live join now uses the app slot’s **Client topic** (`3020/Client/<CLIID>`) for `30011`/`30012`, which is required for the cloud to offer media. Live video still depends on the entrance station actually ringing/offering to this slot; if it does not, the cloud recording fetch above is the fallback.

## HA events

Use these in automations:

- `aiphone_ixg_incoming_call` — `cid`, `display`, `last_caller`, `source_no`,
  `priority`, `raw`
- `aiphone_ixg_door_release` — `phase`, `client_id`, `terminal_name`, `key_no`,
  `door_name`, `unlock_name`, `cert_type`, `timestamp`, `raw`
- `aiphone_ixg_unregistered` — the cloud deregistered the app slot

Example automation:

```yaml
alias: Doorbell announce
trigger:
  - platform: event
    event_type: aiphone_ixg_incoming_call
action:
  - service: notify.google_home
    data:
      message: "Someone is at the {{ trigger.event.data.last_caller }}"
```

(The exact notify service depends on your Google Home/Nabu Casa setup.)

## Google Home

Direct Google Home integration would require a Smart Home Action (OAuth, public
HTTPS endpoint, device traits, camera streaming constraints). The practical
route is Home Assistant as the hub: expose the doorbell/lock/camera entities to
Google Home via **Nabu Casa Cloud → Google Assistant**, or use a Google
Assistant SDK / TTS notify service for announcements.

## Limitations

- **One subscriber per ring.** The cloud admits one video subscriber per call;
  if the phone app joins first, the integration may get `RSLT=400` and no video.
- **Local station unlocks may not reach the cloud.** App-originated unlock
  requests (`26021`) and cloud unlock notifications (`29003`) are captured;
  a door release made locally on a tenant station may not be published.
- **Property-wide topic.** The integration subscribes to the property namespace
  because app unlock requests are published there, then filters strictly to the
  configured room's app-slot CLIIDs, room/client topics, HHID, and terminals.
  Other units' messages are discarded before state handling.
- **Camera** is snapshot/last-frame oriented. Live HA streaming would need an
  additional HLS/RTSP path.
- **Monitor media has two paths.** The entrance station may send a direct
  `30021` SDP offer (answered with `31021`), or the cloud room is joined with
  `30011`/`31011`/`30012`. If the station and Home Assistant are on different
  VLANs, the direct path may not carry RTP; the cloud-room path is then
  required. The log shows which path was used.
- **Monitor needs a target station.** The last caller's `SRCNO` is remembered
  and persisted; ring the doorbell once after installing before pressing
  Monitor the first time.
- **Live video requires the slot in the live call group.** Cloud recording fetch works independently and is automatic after each call.
- Firmware/cloud changes can break the protocol. Use on equipment you own.

## Troubleshooting

| Symptom | Fix |
|---|---|
| “room_client_ids is missing” | Run `npm run refresh-room` in the bridge and paste the updated credentials. |
| MQTT not connected | Check outbound 8883, system clock, and that the app slot is still registered. |
| App shows “Functionality limited / EULA” | Run `npm run accept-eula -- --yes` in the bridge, then reopen the app. |
| `passive answer setup failed` / `Failed to set remote video description send parameters` | Fixed in 0.1.1: the integration now registers the H.264 profile offered by IXG with aiortc. The HA log prints the cloud's `m=video` block so the offered profile is visible. |
| `monitor: 24021 ... timeout` | The monitor request was not accepted. 0.1.4 sends MID 23021 first (like the IXG app) with `SRCNO`/`DESTNO`; `DESTNO` is remembered from the last ring and persisted across HA restarts. Ring the doorbell once after installing, then press Monitor. |
| `monitor: 24021 RSLT=486` | `REP_BUSY`: the station is already in a monitor/call, often because a previous session was not released. End it on the station/app, or power-cycle the IXGW gateway. 0.1.5 sends `23003`/`30031` on teardown so this should not recur. |
| `monitor: 24021 RSLT=404/481` | `not found`: no target station. Ring the doorbell once so `DESTNO` is learned, then press Monitor. |
| `monitor: 24021 RSLT=480` | `REP_UNAVAILABLE`. 0.1.5 keeps waiting for the station's `30021` offer instead of aborting; the log prints `SRCNO`/`DESTNO`. |
| `monitor: direct 30021 offer` / `31021 sent` | The entrance station offered its media directly. The integration answered and started recording. If no RTP arrives, the station cannot reach the HA host (different VLAN); the cloud room path (`30011`/`31011`) is the fallback. |
| `monitor: 31011 ... timeout` | The monitor room path did not produce a subscriber offer. 0.1.4 falls back to waiting for the station's direct `30021` offer. Check the `IXG signaling` log lines. |
| Unhandled `RTCIceTransport is closed` task | Suppressed in 0.1.2; aiortc's internal `__connect()` task is now consumed during teardown. |
| Monitor pressed while the doorbell is ringing | A ring stores the only video slot; monitor is skipped. A ring now also pre-empts (cancels) a running monitor. |
| Camera blank right after ring | DTLS + first H264 keyframe can take 1–3 s; check HA logs for `aiortc`/`passive track`. |
| No door-release events from a tenant station | Local station unlocks may never reach the cloud; only app/cloud unlock events are visible. |
| Google Home doesn’t see the camera | Expose it through Nabu Casa/Google Assistant; some Google displays support only specific stream types. |

## Attribution

This integration is derived from
[`yufeikang/hass-aiphone`](https://github.com/yufeikang/hass-aiphone) (MIT),
which reverse-engineered the Aiphone WP-2MED cloud/WebRTC protocol. The IXG
transport, registration model, topic filtering, door-release events, and
entities were adapted for this project. The original MIT license is included in
`custom_components/aiphone_ixg/LICENSE`.

## Disclaimer

Unofficial interoperability project for equipment you own. Use may violate the
manufacturer's terms of service. Firmware updates can break it. The app slot's
private key can answer calls and release doors; keep your HA configuration and
backups private.
