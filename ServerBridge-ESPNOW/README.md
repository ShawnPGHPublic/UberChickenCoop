# Server-Bridge for ESP-NOW/MQTT
Projects file is the bridge controller for an ESP32 device

**ServerBridge-ESPNOW**
This project serves as a bridge to handle incoming ESP-NOW messages from remote devices.  It translates the messages and rebroadcasts them to an MQTT broker. It also takes MQTT commands and sends them to the correct clients.

Bridge also reports the attached remoted device MAC ids and it current WiFi dB status

## Rev 3.2 reconnect

`src/server_esp32.cpp` no longer publishes MQTT from the ESP-NOW callback, and it no longer calls `WiFi.reconnect()` on every loop. If Wi-Fi stays down for 30 seconds, or MQTT stays down for 90 seconds, the ESP32 reboots. After 20 seconds offline the MQTT client is force-stopped and started again. The client id is `ENB_` plus the STA MAC. Keepalive is 90 seconds.

Build and flash from this folder with PlatformIO (`pio run -t upload`). Serial log is 115200.
