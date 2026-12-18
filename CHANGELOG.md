# Changelog

All notable changes to this repository will be documented in this file.

The format is based on [Keep a Changelog](http://keepachangelog.com/en/1.0.0/) and this project adheres to [Semantic Versioning](http://semver.org/spec/v2.0.0.html).

## Unreleased

### Upgrade Notes

### Known Issues

### Added

Added Sonarqube scanner

- Rate-limited teleop transport timing and tests for burst input, service ordering,
  output backpressure and optional M2 watchdog integration.
- PICO app topics in the app publish allowlist: `/aeirobot/pico/tracking`, `/aeirobot/pico/buttons`,
  `/aeirobot/pico/body`, `/aeirobot/pico/body_status` (read by `aeirobot_pico_bridge`). Devices that already
  have `config/security/tcp_access_policy.yaml` keep their copy — add the four names in the ASH Security tab.
- PICO screen calibration topics (`aeirobot_pico_bridge` 0.3.0): `/aeirobot/pico/calibrate` in the publish allowlist,
  `/aeirobot/pico/calibration_status` in the subscribe allowlist. Devices with their own copy need both added in the ASH Security tab.

### Changed

- M2 waist stick input is one `geometry_msgs/Vector3` topic `/aeirobot/teleop/waist_xz_jog`
  (x = left stick left/right, right + = chest forward; z = left stick up/down, up + = raise) in both the
  latest-value input list and the app publish allowlist. The old `/aeirobot/teleop/waist_jog` (Float32, height only)
  is removed — the HMD app must send the new topic.
- Coalesce allowlisted continuous teleop state within available TCP batches and
  expire locally queued state after 100 ms; keep command/service ordering.
- Wake outgoing senders on updates and retain only recent left/right VR images.

### Deprecated

### Removed

### Fixed

- Reuse identical Unity topic registrations without blocking the input reader.
- Preserve protocol messages under output backpressure and close stalled clients
  rather than blocking input dispatch.
- Exit on initial port-bind failure without leaving an inactive endpoint running.
- Send the handshake before cached state and clean up sender threads on disconnect.

## [0.7.0] - 2022-02-01

### Added

Added Sonarqube scanner

Send information during hand shaking for ros and package version checks

Send service response as one queue item


## [0.6.0] - 2021-09-30

Add the [Close Stale Issues](https://github.com/marketplace/actions/close-stale-issues) action

### Upgrade Notes

### Known Issues

### Added

Support for queue_size and latch for publishers. (https://github.com/Unity-Technologies/ROS-TCP-Endpoint/issues/82)

### Changed

### Deprecated

### Removed

### Fixed

## [0.5.0] - 2021-07-15

### Upgrade Notes

Upgrade the ROS communication to support ROS2 with Unity

### Known Issues

### Added

### Changed

### Deprecated

### Removed

### Fixed

## [0.4.0] - 2021-05-27

Note: the logs only reflects the changes from version 0.3.0

### Upgrade Notes

RosConnection 2.0: maintain a single constant connection from Unity to the Endpoint. This is more efficient than opening one connection per message, and it eliminates a whole bunch of user issues caused by ROS being unable to connect to Unity due to firewalls, proxies, etc.

### Known Issues

### Added

Add a link to the Robotics forum, and add a config.yml to add a link in the Github Issues page

Add linter, unit tests, and test coverage reporting

### Changed

Improving the performance of the read_message in client.py, This is done by receiving the entire message all at once instead of reading 1024 byte chunks and stitching them together as you go.

### Deprecated

### Removed

Remove outdated handshake references

### Fixed
