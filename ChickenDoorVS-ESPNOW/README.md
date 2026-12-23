# Uber Chicken Door Controller
Projects file is the main controller of the chicken door

**ChickenDoorVS-ESPNOW**
This project controls the opening and closing of the door.  It uses a ESP32 controller to control and communicates to a bridge ESP32 using the ESP-NOW protocol.

Door is open and closed via a Motor controller board

Listens for a manual toggle switch

**Has the following sensors:**
Door open contact
Door close contact
Battery voltage

## Radio and power

Remote open and relay stay available in under a second, so the door does not deep-sleep after boot. The radio stays on the bridge channel with promiscuous mode off. Modem sleep stays off because a classic ESP32 drops ESP-NOW receives while the modem is asleep.

Status is still sent about every 10 minutes. Each message type keeps only one queued payload, so a dead link cannot stack updates.

If the bridge stops acknowledging, the door sends one short registration probe and then backs off from 1 second to 30 seconds. It does not retry in a tight loop. A full channel sweep runs at boot and then at most every 3 minutes while the link is still down. Between sweeps the radio stays on the last channel so a command can still get through.