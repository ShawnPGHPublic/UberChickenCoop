#include <Arduino.h>
#include <esp_now.h>
#include <esp_wifi.h>
#include <WiFi.h>

#include <freertos/FreeRTOS.h>

#include <deque>

#include "TimeHandler.h"

// ---------------- Pins ----------------
// L298N motor driver pins
const int IN1 = 25;
const int IN2 = 26;
const int ENA = 33; // PWM pin

// Relay pin
const int RELAY1_PIN = 4;

// Door limit switches (INPUT_PULLUP, LOW = engaged)
const int DOOR_OPENED_PIN = 14;
const int DOOR_CLOSED_PIN = 27;

// Toggle switch position
const int MANUAL_DOOR_SWITCH_PIN = 18;

// Battery sense divider
const int BATTERY_PIN = 34;
unsigned long lastCheckTime = 0;
#define ADC_REFERENCE 3.3
#define ADC_RESOLUTION 4096.0
#define R1             30000.0
#define R2             7500.0
#define VOLT_OFFSET     .4

// Motor speed (0-255 for 8-bit PWM)
const int motorSpeed = 85;
const int openTime = 3500;
const int closeTime = 3400;

volatile bool closeDoor = false;
volatile bool openDoor = false;

// Server MAC — boot the server once and paste its printed MAC here
static uint8_t SERVER_MAC[] = {0xE0, 0x8C, 0xFE, 0x41, 0x29, 0xE0};
static uint8_t SERVER_CHANNEL = 7; // MUST match the server's channel

RTC_DATA_ATTR int lastServerChannel = -1;
RTC_DATA_ATTR uint8_t lastServerMac[6];

unsigned long lastTimeUpdateSecs = 0;
int64_t lastTimeOffsetSecs = 0; // unix seconds minus millis()/1000

volatile int8_t g_rssi = 0;

// ---------------- Message types (keep in sync with server) ----------------
enum MsgType : uint8_t {
  MSG_REGISTER = 1
  ,MSG_IMG_START = 2
  ,MSG_IMG_CHUNK = 3
  ,MSG_IMG_END = 4
  ,MSG_DHT = 5
  ,MSG_CMD_POLL = 6
  ,MSG_CMD = 7
  ,MSG_IMG_ACK = 8
  ,MSG_IMG_NACK = 9
  ,MSG_FLASHENABLED = 10
  ,MSG_SETFLASHON = 11
  ,MSG_WIFIDB = 12
  ,MSG_SLEEPDELAY = 13
  ,MSG_REGREQ = 14
  ,MSG_ACK = 15
  ,MSG_MOTION = 16
  ,MSG_ERROR = 17
  ,MSG_IGNOREMOTION = 18
  ,MSG_FRAMESIZE = 19
  ,MSG_QUALITY = 20
  ,MSG_OPENSTATE = 21
  ,MSG_CLOSESTATE = 22
  ,MSG_RELAY1 = 23
  ,MSG_VOLTAGE = 24
  ,MSG_DEVICETIME = 25
  ,MSG_GETDEVICETIME = 26
  ,MSG_DOORSTATE = 27
};

enum CmdType : uint8_t {
  CMD_NONE = 0
  ,CMD_SNAPSHOT = 1
  ,CMD_FLASHENABLED = 2
  ,CMD_SETFLASHON = 3
  ,CMD_SETSLEEPDELAY = 4
  ,CMD_GETWIFIDB = 5
  ,CMD_IGNOREMOTION = 6
  ,CMD_FRAMESIZE = 7
  ,CMD_QUALITY = 8
  ,CMD_RELAY1 = 9
  ,CMD_OPENCLOSEDOOR = 10
  ,CMD_SETDEVICETIME = 11
};

#define CMDINFO_VERSION 1

struct __attribute__((packed)) CmdInfo {
  uint8_t msgID; // Always MSG_CMD
  CmdType cmdID;
  uint8_t version;
  uint8_t bufferLength; // Length of buffer following this
};
static_assert(sizeof(CmdInfo) == 4, "CmdInfo layout changed");

static const uint8_t WIFI_BROADCAST_ADDR[6] = {0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF};

#define DISCOVERY_MAGIC   0xC0FFFF01UL
#define PROTOCOL_VERSION  1

struct __attribute__((packed)) DiscoveryMsg {
  uint8_t messageID;
  uint32_t magic;
  uint8_t version;
  uint8_t channel;       // server's WiFi channel (valid in RESP)
  uint8_t bridge_mac[6]; // server's STA MAC
};

// ---------------- Queues (loop() context only) ----------------
#define MAX_MESSAGES 20
struct MsgInfo {
  MsgType msgType;
  uint8_t bufferLen;
  uint8_t* buffer;
};

#define MAX_COMMANDS 10
struct CmdQInfo {
  CmdType cmdType;
  uint8_t bufferLen;
  uint8_t* buffer;
};

std::deque<MsgInfo> sendMsgQ;
std::deque<CmdQInfo> processCmdQ;

const uint8_t discoverChannels[] = {7, 6, 11, 1, 2, 3, 4, 5, 8, 9, 10};
const uint8_t TRIES_PER_CHANNEL = 2;
const uint32_t WAIT_PER_TRY_MS = 350;

struct DiscoveredServer {
  uint8_t mac[6];
  uint8_t channel;
};

#define MAX_SEND_FAIL_CNT    20
#define MAX_SERVER_TIMEOUT   (20UL * 60UL * 1000UL)
#define UPDATE_DEVICETIME    (15UL * 60UL)        // seconds
#define UPDATE_STATUS_TIME   (10UL * 60UL * 1000UL) // milliseconds
#define FULL_SWEEP_INTERVAL  (3UL * 60UL * 1000UL)
#define SEND_BACKOFF_MIN_MS  1000UL
#define SEND_BACKOFF_MAX_MS  30000UL
#define SEND_ATTEMPTS        2
#define SEND_ATTEMPT_TIMEOUT_MS 200
#define LISTEN_PROBE_MIN_MS  2000UL
#define LISTEN_PROBE_MAX_MS  30000UL

// Unix time before this is treated as "not synced yet" (2020-01-01)
static const uint64_t MIN_PLAUSIBLE_UNIX_TIME = 1577836800ULL;

DiscoveredServer foundServer;
volatile bool haveServer = false;
volatile bool discoverAck = false;
uint32_t lastServerContactMs = 0;
uint32_t lastFullSweepMs = 0;
int sendFailCnt = 0;

uint32_t nextSendAttemptMs = 0;
uint32_t sendBackoffMs = SEND_BACKOFF_MIN_MS;

uint32_t nextListenProbeMs = 0;
uint32_t listenBackoffMs = LISTEN_PROBE_MIN_MS;

// 0 = waiting for send callback, 1 = ACK, -1 = FAIL
volatile int8_t txState = 0;
volatile bool txWait = false;

bool doorOpen = false;
int doorOpenedLimit = -1;
int doorClosedLimit = -1;
int doorToggleSwitch = -1;

bool closeDoorTriggered = false;
bool openDoorTriggered = false;

// ---------------- RX ring: Wi-Fi task -> loop() ----------------
// The ESP-NOW receive callback runs in the Wi-Fi task. It must not touch
// std::deque, peers or the radio channel. It only copies the frame here.
static const int RX_RING_SLOTS = 6;
static const int RX_MAX_PAYLOAD = 250;

struct RxSlot {
  uint8_t mac[6];
  uint16_t len;
  int8_t rssi;
  uint8_t data[RX_MAX_PAYLOAD];
};

static RxSlot rxRing[RX_RING_SLOTS];
static volatile uint8_t rxHead = 0;
static volatile uint8_t rxTail = 0;
static portMUX_TYPE rxMux = portMUX_INITIALIZER_UNLOCKED;

// ---------------- Debounced inputs ----------------
struct DebouncedInput {
  uint8_t pin;
  int stable;
  int candidate;
  uint32_t candidateSince;
  uint32_t holdMs;

  void begin(uint8_t p, uint32_t hold)
  {
    pin = p;
    holdMs = hold;
    pinMode(pin, INPUT_PULLUP);
    stable = candidate = digitalRead(pin);
    candidateSince = millis();
  }

  int read()
  {
    int raw = digitalRead(pin);
    if (raw != candidate)
    {
      candidate = raw;
      candidateSince = millis();
    }
    else if (candidate != stable && (millis() - candidateSince) >= holdMs)
    {
      stable = candidate;
    }
    return stable;
  }

  int raw() const { return digitalRead(pin); }
};

DebouncedInput doorOpenedSwitch;
DebouncedInput doorClosedSwitch;
DebouncedInput manualDoorSwitch;

// ---------------- Forward declarations ----------------
bool discoverBridges(uint32_t timeout_ms);
void lockChannel(uint8_t ch);
void addPeer(const uint8_t* mac, int channel);
void radioArmedForCommands();
void queueSendMsgString(MsgType msgType, const char* str);
void queueSendMsgBool(MsgType msgType, bool on);
void queueSendMsgInt32(MsgType msgType, int32_t val);
void queueSendMsgUInt64(MsgType msgType, uint64_t val);
void printDoorState();
void processQCommands(int max);
void checkDoorStateChange();
void checkManualDoorSwitch();
void runMotorClose();
void runMotorOpen();
void serviceLocalDoor();
static void drainRxRing();

// ---------------- Small helpers ----------------
const char* macToTopicId(const uint8_t* mac)
{
  static char s[13];
  for (int i = 0; i < 6; i++) sprintf(s + i * 2, "%02X", mac[i]);
  s[12] = 0;
  return s;
}

static bool hasValidTime()
{
  if (0 == lastTimeOffsetSecs) return false;
  int64_t t = (int64_t)(millis() / 1000UL) + lastTimeOffsetSecs;
  return (uint64_t)t >= MIN_PLAUSIBLE_UNIX_TIME;
}

static uint64_t currentUnixTime()
{
  return (uint64_t)((int64_t)(millis() / 1000UL) + lastTimeOffsetSecs);
}

// ---------------- Motor PWM (LEDC, core 2.x and 3.x) ----------------
static const uint32_t MOTOR_PWM_HZ = 1000;
static const uint8_t MOTOR_PWM_BITS = 8;

static void motorPwmWrite(int duty)
{
#if defined(ESP_ARDUINO_VERSION) && ESP_ARDUINO_VERSION >= ESP_ARDUINO_VERSION_VAL(3, 0, 0)
  ledcWrite(ENA, (uint32_t)duty);
#else
  ledcWrite(0, (uint32_t)duty); // channel 0
#endif
}

static void motorPwmInit()
{
#if defined(ESP_ARDUINO_VERSION) && ESP_ARDUINO_VERSION >= ESP_ARDUINO_VERSION_VAL(3, 0, 0)
  if (!ledcAttach(ENA, MOTOR_PWM_HZ, MOTOR_PWM_BITS))
  {
    Serial.println("ledcAttach failed");
  }
#else
  ledcSetup(0, MOTOR_PWM_HZ, MOTOR_PWM_BITS);
  ledcAttachPin(ENA, 0);
#endif
  motorPwmWrite(0);
}

// ---------------- Peers / radio ----------------
void addPeer(const uint8_t* mac, int channel)
{
  if (nullptr == mac) return;

  esp_now_peer_info_t peer = {};
  memcpy(peer.peer_addr, mac, 6);
  peer.channel = (uint8_t)channel;
  peer.encrypt = false; // broadcast + encryption is never allowed

  esp_err_t err = esp_now_add_peer(&peer);
  if (err == ESP_ERR_ESPNOW_EXIST)
  {
    // Existing peer may be pinned to a stale channel. Drop and re-add so the
    // channel pin matches what we want now.
    esp_now_del_peer(mac);
    err = esp_now_add_peer(&peer);
  }

  if (err != ESP_OK)
  {
    Serial.printf("addPeer failed %s (%d): %s\n",
                  macToTopicId(mac), channel, esp_err_to_name(err));
  }
}

void radioArmedForCommands()
{
  esp_wifi_set_promiscuous(false);
  esp_wifi_set_ps(WIFI_PS_NONE);
}

void lockChannel(uint8_t ch)
{
  if (ch < 1 || ch > 13)
  {
    Serial.printf("lockChannel: invalid channel %u\n", (unsigned)ch);
    ch = 1;
  }
  esp_wifi_set_promiscuous(true);
  esp_wifi_set_channel(ch, WIFI_SECOND_CHAN_NONE);
  radioArmedForCommands();
}

// ---------------- Send queue ----------------
bool upsertQueuedMessage(MsgType msgType, const uint8_t* buf, int bufLen)
{
  for (size_t i = 0; i < sendMsgQ.size(); i++)
  {
    MsgInfo& c = sendMsgQ[i];
    if (c.msgType != msgType) continue;

    if (c.buffer && c.bufferLen == bufLen && 0 == memcmp(c.buffer, buf, bufLen))
    {
      return true; // identical payload already pending
    }

    uint8_t* nbuf = (uint8_t*)malloc(bufLen);
    if (nullptr == nbuf) return true; // keep the old one
    free(c.buffer);
    memcpy(nbuf, buf, bufLen);
    c.buffer = nbuf;
    c.bufferLen = (uint8_t)bufLen;
    return true;
  }
  return false;
}

void queueSendMessage(const uint8_t* buf, int bufLen)
{
  if (bufLen <= 0)
  {
    Serial.println("queueSendMessage: buffer empty");
    return;
  }
  if (bufLen > RX_MAX_PAYLOAD)
  {
    Serial.printf("queueSendMessage: too large (%d)\n", bufLen);
    return;
  }

  MsgType msgType = (MsgType)buf[0];
  if (upsertQueuedMessage(msgType, buf, bufLen)) return;

  if (sendMsgQ.size() >= MAX_MESSAGES)
  {
    Serial.println("queueSendMessage: Q filled");
    return;
  }

  uint8_t* clientBuf = (uint8_t*)malloc(bufLen);
  if (nullptr == clientBuf)
  {
    Serial.printf("queueMessage: Malloc failed (%d)\n", bufLen);
    return;
  }

  memcpy(clientBuf, buf, bufLen);
  MsgInfo info;
  info.msgType = msgType;
  info.buffer = clientBuf;
  info.bufferLen = (uint8_t)bufLen;
  sendMsgQ.push_back(info);
}

// ---------------- Payload readers (bounds-checked) ----------------
bool GetPayloadBool(const uint8_t* payload, int len)
{
  if (len < (int)sizeof(CmdInfo) + 1) return false;
  return (0 != *(payload + sizeof(CmdInfo)));
}

uint32_t GetPayloadInt32(const uint8_t* payload, int len)
{
  int32_t val = 0;
  if (len >= (int)(sizeof(CmdInfo) + sizeof(int32_t)))
  {
    memcpy(&val, payload + sizeof(CmdInfo), sizeof(int32_t));
  }
  return (uint32_t)val;
}

uint64_t GetPayloadUint64(const uint8_t* payload, int len)
{
  uint64_t val = 0;
  if (len >= (int)(sizeof(CmdInfo) + sizeof(uint64_t)))
  {
    memcpy(&val, payload + sizeof(CmdInfo), sizeof(uint64_t));
  }
  return val;
}

// ---------------- Queue helpers ----------------
void queueSendMsgBool(MsgType msgType, bool on)
{
  uint8_t pkt[5];
  pkt[0] = msgType; pkt[1] = 0; pkt[2] = 0; pkt[3] = 0;
  memcpy(pkt + 4, &on, 1);
  queueSendMessage(pkt, sizeof(pkt));
}

void queueSendMsgInt32(MsgType msgType, int32_t val)
{
  uint8_t pkt[8];
  pkt[0] = msgType; pkt[1] = 0; pkt[2] = 0; pkt[3] = 0;
  memcpy(pkt + 4, &val, 4);
  queueSendMessage(pkt, sizeof(pkt));
}

void queueSendMsgUInt64(MsgType msgType, uint64_t val)
{
  uint8_t pkt[12];
  pkt[0] = msgType; pkt[1] = 0; pkt[2] = 0; pkt[3] = 0;
  memcpy(pkt + 4, &val, 8);
  queueSendMessage(pkt, sizeof(pkt));
}

void queueSendMsgString(MsgType msgType, const char* str)
{
  if (nullptr == str) return;

  size_t len = strlen(str);
  // 1 byte type + 1 byte length + characters, must fit the ESP-NOW limit.
  if (len > (RX_MAX_PAYLOAD - 2))
  {
    len = RX_MAX_PAYLOAD - 2;
  }

  uint8_t* pkt = (uint8_t*)malloc(len + 3);
  if (nullptr == pkt) return;

  pkt[0] = msgType;
  pkt[1] = (uint8_t)len;
  memcpy(pkt + 2, str, len + 1); // include terminator

  queueSendMessage(pkt, (int)(len + 2));
  free(pkt);
}

bool sendRequest(const uint8_t* mac)
{
  uint8_t regInfo[4] = {MSG_REGREQ, PROTOCOL_VERSION, 0, 0};
  esp_err_t err = esp_now_send(mac, (uint8_t*)regInfo, sizeof(regInfo));
  if (err != ESP_OK)
  {
    Serial.printf("esp_now_send failed: %s (0x%X)\n", esp_err_to_name(err), err);
    return false;
  }
  return true;
}

// ---------------- Door state ----------------
void printDoorState()
{
  const char* opened = "OPEN";
  const char* closed = "CLOSED";
  const char* unknown = "UNKNOWN";
  const char* curState;

  int openedReading = doorOpenedSwitch.read();
  int closedReading = doorClosedSwitch.read();

  Serial.print("Door open state: ");
  curState = (LOW == openedReading) ? opened : unknown;
  Serial.println(curState);
  queueSendMsgString(MSG_OPENSTATE, curState);

  Serial.print("Door close state: ");
  curState = (LOW == closedReading) ? closed : unknown;
  Serial.println(curState);
  queueSendMsgString(MSG_CLOSESTATE, curState);

  if (LOW == openedReading && LOW == closedReading)
  {
    // Both limits engaged: wiring fault, report the last known position.
    Serial.println("Door fault: both limit switches engaged");
  }
  else if (LOW == openedReading)
  {
    doorOpen = true;
  }
  else if (LOW == closedReading)
  {
    doorOpen = false;
  }
  else
  {
    // Neither limit engaged: mid-travel or switch failure. Keep last known
    // position rather than inventing CLOSED.
    Serial.println("Door state unknown: neither limit switch engaged");
  }

  queueSendMsgBool(MSG_DOORSTATE, doorOpen);
}

void setDoorPosition(bool open)
{
  Serial.print("setDoorPosition: ");
  Serial.println(open ? "OPEN" : "CLOSE");

  if (open) openDoor = true;
  else closeDoor = true;
}

void setInsideCamRelay(bool enable)
{
  Serial.print("setRelay1: ");
  Serial.println(enable ? "ON" : "OFF");

  digitalWrite(RELAY1_PIN, enable ? HIGH : LOW);
  queueSendMsgBool(MSG_RELAY1, enable);
}

// ---------------- Command handling ----------------
static void processCommand(const uint8_t* buf, int len)
{
  CmdInfo* cmdInfo = (CmdInfo*)buf;

  Serial.print("Process Cmd: ");
  Serial.println(cmdInfo->cmdID);

  switch (cmdInfo->cmdID)
  {
    case CMD_NONE:
      break;

    case CMD_GETWIFIDB:
      Serial.println("CMD_GETWIFIDB");
      queueSendMsgInt32(MSG_WIFIDB, g_rssi);
      break;

    case CMD_RELAY1:
      if (cmdInfo->bufferLength > 0)
      {
        bool b = GetPayloadBool(buf, len);
        Serial.printf("CMD_RELAY1: %d\n", (int)b);
        setInsideCamRelay(b);
      }
      break;

    case CMD_OPENCLOSEDOOR:
      if (cmdInfo->bufferLength > 0)
      {
        bool b = GetPayloadBool(buf, len);
        Serial.printf("CMD_OPENCLOSEDOOR: %d\n", (int)b);
        setDoorPosition(b);
      }
      break;

    case CMD_SETDEVICETIME:
      if (cmdInfo->bufferLength > 0)
      {
        uint64_t realTimeSecs = GetPayloadUint64(buf, len);
        Serial.printf("CMD_SETDEVICETIME: %llu\n", (unsigned long long)realTimeSecs);

        if (realTimeSecs < MIN_PLAUSIBLE_UNIX_TIME)
        {
          Serial.println("CMD_SETDEVICETIME: implausible time, ignored");
          break;
        }

        int64_t devTimeSecs = (int64_t)(millis() / 1000UL);
        lastTimeOffsetSecs = (int64_t)realTimeSecs - devTimeSecs;
        Serial.printf("DevTime: %lld Offset: %lld\n",
                      (long long)devTimeSecs, (long long)lastTimeOffsetSecs);
        lastTimeUpdateSecs = (unsigned long)devTimeSecs;
      }
      break;

    default:
      {
        String s = "Unknown CMD ";
        s += cmdInfo->cmdID;
        queueSendMsgString(MSG_ERROR, s.c_str());
      }
      break;
  }
}

bool isNewCmd(CmdType cmdType, const uint8_t* buf, int bufLen)
{
  bool notFound = true;

  for (const CmdQInfo& c : processCmdQ)
  {
    if (c.cmdType != cmdType) continue;
    if (c.bufferLen != bufLen) continue;

    if (0 == bufLen || 0 == memcmp(c.buffer, buf, bufLen))
    {
      notFound = false;
      break;
    }
  }

  if (!notFound)
  {
    Serial.printf("Duplicate command: %d\n", cmdType);
  }
  return notFound;
}

void queueProcessCmd(const uint8_t* buf, int bufLen)
{
  if (bufLen < (int)sizeof(CmdInfo))
  {
    Serial.println("queueProcessCmd: buffer too small");
    return;
  }

  if (processCmdQ.size() >= MAX_COMMANDS)
  {
    Serial.println("queueProcessCmd: Q filled");
    return;
  }

  CmdInfo* cmdInfo = (CmdInfo*)buf;
  if (!isNewCmd(cmdInfo->cmdID, buf, bufLen)) return;

  CmdQInfo info;
  info.cmdType = cmdInfo->cmdID;

  uint8_t* clientBuf = (uint8_t*)malloc(bufLen);
  if (nullptr == clientBuf)
  {
    Serial.printf("queueProcessCmd: Malloc failed (%d)\n", bufLen);
    return;
  }

  memcpy(clientBuf, buf, bufLen);
  info.buffer = clientBuf;
  info.bufferLen = (uint8_t)bufLen;
  processCmdQ.push_back(info);
}

void processQCommands(int max)
{
  int procCnt = 0;

  while ((processCmdQ.size() > 0) && (procCnt < max))
  {
    CmdQInfo info = processCmdQ.front();
    processCommand(info.buffer, info.bufferLen);

    if (info.bufferLen > 0)
    {
      free(info.buffer);
    }

    processCmdQ.pop_front();
    procCnt++;
  }
}

// ---------------- ESP-NOW receive path ----------------
static void linkRxAlive()
{
  lastServerContactMs = millis();
  sendFailCnt = 0;
  sendBackoffMs = SEND_BACKOFF_MIN_MS;
  nextSendAttemptMs = 0;
}

// Runs in loop() context only.
static void handleEspNowPacket(const uint8_t* mac, const uint8_t* data, int len)
{
  if (nullptr == data || len < 1 || nullptr == mac) return;

  MsgType msgType = (MsgType)data[0];
  Serial.printf("Message received: %d\n", (int)msgType);

  switch (msgType)
  {
    case MSG_REGISTER:
      {
        Serial.println("MSG_REGISTER");
        if (len < (int)sizeof(DiscoveryMsg))
        {
          Serial.println("MSG_REGISTER: short packet");
          break;
        }

        DiscoveryMsg msg;
        memcpy(&msg, data, sizeof(msg));

        if (msg.magic != DISCOVERY_MAGIC || msg.version != PROTOCOL_VERSION)
        {
          Serial.println("MSG_REGISTER: bad magic/version");
          break;
        }
        if (msg.channel < 1 || msg.channel > 13)
        {
          Serial.printf("MSG_REGISTER: invalid channel %u\n", (unsigned)msg.channel);
          break;
        }

        Serial.printf("Reg MAC: %s  bridge_mac: ", macToTopicId(mac));
        Serial.println(macToTopicId(msg.bridge_mac));
        Serial.printf("Reg channel: %u\n", (unsigned)msg.channel);

        if (foundServer.channel > 0 &&
            (msg.channel != foundServer.channel ||
             0 != memcmp(foundServer.mac, mac, sizeof(foundServer.mac))))
        {
          Serial.printf("Remove old server: %s\n", macToTopicId(foundServer.mac));
          esp_now_del_peer(foundServer.mac);
          haveServer = false;
        }

        if (!haveServer)
        {
          memcpy(foundServer.mac, mac, sizeof(foundServer.mac));
          foundServer.channel = msg.channel;

          lockChannel(foundServer.channel);
          addPeer(foundServer.mac, foundServer.channel);

          haveServer = true;
          lastServerChannel = foundServer.channel;
          memcpy(lastServerMac, foundServer.mac, sizeof(foundServer.mac));

          Serial.printf("Server Registered: %s (%d)\n",
                        macToTopicId(foundServer.mac), foundServer.channel);
        }
        else
        {
          Serial.printf("Server Already Registered: %s (%d)\n",
                        macToTopicId(foundServer.mac), foundServer.channel);
          lastServerChannel = foundServer.channel;
          memcpy(lastServerMac, foundServer.mac, sizeof(foundServer.mac));
        }

        discoverAck = true;
        linkRxAlive();
      }
      break;

    case MSG_CMD:
      Serial.println("MSG_CMD");
      linkRxAlive();
      if (len >= (int)sizeof(CmdInfo))
      {
        queueProcessCmd(data, len);
      }
      break;

    default:
      break;
  }
}

static void drainRxRing()
{
  for (;;)
  {
    RxSlot slot;
    bool have = false;

    portENTER_CRITICAL(&rxMux);
    if (rxTail != rxHead)
    {
      slot = rxRing[rxTail];
      rxTail = (uint8_t)((rxTail + 1) % RX_RING_SLOTS);
      have = true;
    }
    portEXIT_CRITICAL(&rxMux);

    if (!have) return;

    handleEspNowPacket(slot.mac, slot.data, slot.len);
  }
}

// Runs in the Wi-Fi task: copy only, no Serial, no peers, no channel changes.
static void onEspNowRx(const uint8_t* mac, const uint8_t* data, int len, int8_t rssi)
{
  if (nullptr == mac || nullptr == data || len < 1 || len > RX_MAX_PAYLOAD) return;

  g_rssi = rssi;

  portENTER_CRITICAL(&rxMux);
  uint8_t next = (uint8_t)((rxHead + 1) % RX_RING_SLOTS);
  if (next != rxTail)
  {
    RxSlot& s = rxRing[rxHead];
    memcpy(s.mac, mac, 6);
    s.len = (uint16_t)len;
    s.rssi = rssi;
    memcpy(s.data, data, len);
    rxHead = next;
  }
  portEXIT_CRITICAL(&rxMux);
}

#if defined(ESP_ARDUINO_VERSION) && ESP_ARDUINO_VERSION >= ESP_ARDUINO_VERSION_VAL(3, 0, 0)
static void onDataRecv(const esp_now_recv_info_t* info, const uint8_t* data, int len)
{
  const uint8_t* mac = (info && info->src_addr) ? info->src_addr : nullptr;
  int8_t rssi = g_rssi;
  if (info && info->rx_ctrl)
  {
    rssi = (int8_t)info->rx_ctrl->rssi;
  }
  onEspNowRx(mac, data, len, rssi);
}
#else
static void onDataRecv(const uint8_t* mac, const uint8_t* data, int len)
{
  onEspNowRx(mac, data, len, g_rssi);
}
#endif

static void noteTxStatus(esp_now_send_status_t status)
{
  if (!txWait) return;
  txWait = false;

  if (status == ESP_NOW_SEND_SUCCESS)
  {
    txState = 1;
  }
  else
  {
    txState = -1;
    Serial.printf("TX FAIL (status=%d)\n", (int)status);
  }
}

#if defined(ESP_ARDUINO_VERSION) && ESP_ARDUINO_VERSION >= ESP_ARDUINO_VERSION_VAL(3, 3, 0)
static void onSendCb(const esp_now_send_info_t* tx_info, esp_now_send_status_t status)
{
  (void)tx_info;
  noteTxStatus(status);
}
#else
static void onSendCb(const uint8_t* mac, esp_now_send_status_t status)
{
  (void)mac;
  noteTxStatus(status);
}
#endif

// ---------------- Discovery ----------------
void waitForDiscover(uint32_t ms)
{
  uint32_t start = millis();
  while (!discoverAck && (millis() - start) < ms)
  {
    drainRxRing();
    serviceLocalDoor();
    delay(10);
  }
}

bool testBridge(const uint8_t* mac, int channel)
{
  DiscoveredServer previous = foundServer;
  bool wasConnected = haveServer;

  discoverAck = false;
  haveServer = false;

  lockChannel((uint8_t)channel);

  memcpy(foundServer.mac, mac, sizeof(foundServer.mac));
  foundServer.channel = (uint8_t)channel;

  addPeer(mac, channel);

  for (int t = 0; !discoverAck && (t < TRIES_PER_CHANNEL); t++)
  {
    if (sendRequest(mac))
    {
      waitForDiscover(WAIT_PER_TRY_MS);
    }
  }

  if (discoverAck && haveServer)
  {
    if (wasConnected && (0 != memcmp(previous.mac, foundServer.mac, 6)))
    {
      esp_now_del_peer(previous.mac);
    }
    radioArmedForCommands();
    return true;
  }

  esp_now_del_peer(mac);

  if (wasConnected)
  {
    foundServer = previous;
    haveServer = true;
    lockChannel(foundServer.channel);
    addPeer(foundServer.mac, foundServer.channel);
  }
  else
  {
    haveServer = false;
  }

  radioArmedForCommands();
  return false;
}

// Returns true if a bridge was found. timeout_ms == 0 means no deadline.
bool discoverBridges(uint32_t timeout_ms)
{
  uint32_t deadline = millis() + timeout_ms;
  bool useDeadline = (timeout_ms > 0);

#define DB_EXPIRED() (useDeadline && ((int32_t)(millis() - deadline) >= 0))

  if (-1 != lastServerChannel)
  {
    Serial.println("Try last server");
    if (testBridge(lastServerMac, lastServerChannel)) return true;
    if (DB_EXPIRED()) return haveServer;
    Serial.println("Failed to reach last server");
  }

  bool sameAsLast = (-1 != lastServerChannel)
      && (lastServerChannel == SERVER_CHANNEL)
      && (0 == memcmp(lastServerMac, SERVER_MAC, 6));
  if (!sameAsLast)
  {
    Serial.println("Try hard coded server");
    if (testBridge(SERVER_MAC, SERVER_CHANNEL)) return true;
    if (DB_EXPIRED()) return haveServer;
    Serial.println("Failed to reach hard coded server");
  }

  for (size_t i = 0; i < sizeof(discoverChannels); i++)
  {
    if (DB_EXPIRED()) return haveServer;

    int ch = discoverChannels[i];
    if ((-1 != lastServerChannel) && (ch == lastServerChannel)) continue;
    if (ch == SERVER_CHANNEL) continue;

    if (testBridge(WIFI_BROADCAST_ADDR, ch)) return true;
  }

#undef DB_EXPIRED
  return haveServer;
}

void promiscuousRxCB(void* buf, wifi_promiscuous_pkt_type_t type)
{
  if (type != WIFI_PKT_DATA) return;
  const wifi_promiscuous_pkt_t* pkt = (const wifi_promiscuous_pkt_t*)buf;
  g_rssi = (int8_t)pkt->rx_ctrl.rssi;
}

// ---------------- Local door service ----------------
void stopMotor()
{
  Serial.println("Stopping motor...");
  digitalWrite(IN1, LOW);
  digitalWrite(IN2, LOW);
  motorPwmWrite(0);
}

void runMotorOpen()
{
  if (LOW == digitalRead(DOOR_OPENED_PIN))
  {
    Serial.println("Open requested but door is already open; not driving motor");
    doorOpen = true;
    printDoorState();
    return;
  }

  Serial.println("Running motor forward...");
  Serial.print("Opening");

  digitalWrite(IN1, HIGH);
  digitalWrite(IN2, LOW);
  motorPwmWrite(motorSpeed);

  unsigned long startTime = millis();
  while ((millis() - startTime) < (unsigned long)openTime)
  {
    delay(10);
    drainRxRing();
    processQCommands(4);
    if (LOW == digitalRead(DOOR_OPENED_PIN))
    {
      Serial.println("OPENED");
      break;
    }
  }

  stopMotor();
  doorOpen = true;

  delay(30); // let the debounce settle before reporting
  printDoorState();
}

void runMotorClose()
{
  if (LOW == digitalRead(DOOR_CLOSED_PIN))
  {
    Serial.println("Close requested but door is already closed; not driving motor");
    doorOpen = false;
    printDoorState();
    return;
  }

  Serial.println("Running motor reverse...");
  Serial.print("Closing");

  digitalWrite(IN1, LOW);
  digitalWrite(IN2, HIGH);
  motorPwmWrite(motorSpeed);

  unsigned long startTime = millis();
  while ((millis() - startTime) < (unsigned long)closeTime)
  {
    delay(10);
    drainRxRing();
    processQCommands(4);
    if (LOW == digitalRead(DOOR_CLOSED_PIN))
    {
      Serial.println("CLOSED");
      break;
    }
  }

  stopMotor();
  doorOpen = false;

  delay(30);
  printDoorState();
}

void serviceLocalDoor()
{
  checkDoorStateChange();
  checkManualDoorSwitch();
  processQCommands(4);

  if (closeDoor)
  {
    closeDoor = false;
    runMotorClose();
  }
  else if (openDoor)
  {
    openDoor = false;
    runMotorOpen();
  }
}

// ---------------- Setup ----------------
void setupWiFi()
{
  WiFi.mode(WIFI_STA);
  delay(20);

  Serial.print("Client MAC: ");
  Serial.println(WiFi.macAddress());

  if (esp_now_init() != ESP_OK)
  {
    Serial.println("ESP-NOW init failed");
    while (true) delay(1000);
  }
  esp_now_register_recv_cb(onDataRecv);
  esp_now_register_send_cb(onSendCb);

  esp_wifi_set_promiscuous_rx_cb(promiscuousRxCB);
  radioArmedForCommands();

  queueSendMsgString(MSG_ERROR, "Started");

  Serial.println("Scanning for LAN bridges...");
  lastFullSweepMs = millis();

  if (discoverBridges(15000))
  {
    Serial.println("Bridge found.");
    lastServerContactMs = millis();
    sendFailCnt = 0;
    sendBackoffMs = SEND_BACKOFF_MIN_MS;
    nextSendAttemptMs = 0;
  }
  else
  {
    uint8_t ch = (lastServerChannel > 0) ? (uint8_t)lastServerChannel : SERVER_CHANNEL;
    Serial.println("No bridge found. Staying awake to receive commands.");
    lockChannel(ch);
    nextListenProbeMs = millis() + listenBackoffMs;
  }

  radioArmedForCommands();
}

void setup()
{
  Serial.begin(115200, SERIAL_8N1);
  Serial.setDebugOutput(false);

  btStop();

  if (psramInit())
  {
    Serial.println("PSRAM Init OK");
    if (psramFound())
    {
      Serial.println("PSRAM Found");
    }
  }
  else
  {
    Serial.println("PSRAM Init Failed");
  }

  // Debounced inputs
  manualDoorSwitch.begin(MANUAL_DOOR_SWITCH_PIN, 40);
  doorOpenedSwitch.begin(DOOR_OPENED_PIN, 25);
  doorClosedSwitch.begin(DOOR_CLOSED_PIN, 25);

  doorToggleSwitch = manualDoorSwitch.read();

  // Relay output
  pinMode(RELAY1_PIN, OUTPUT);
  digitalWrite(RELAY1_PIN, LOW);

  // Motor control
  pinMode(IN1, OUTPUT);
  pinMode(IN2, OUTPUT);
  motorPwmInit();
  digitalWrite(IN1, LOW);
  digitalWrite(IN2, LOW);

  // Battery ADC
  analogReadResolution(12);

  setupWiFi();

  lastCheckTime = 0;
  delay(1000);

  queueSendMsgBool(MSG_GETDEVICETIME, true);
}

// ---------------- Periodic status ----------------
void updateStatus()
{
  unsigned long currentTime = millis();

  if ((0 == lastCheckTime) || ((currentTime - lastCheckTime) >= UPDATE_STATUS_TIME))
  {
    Serial.println("Update State");

    printDoorState();

    int adcValue = analogRead(BATTERY_PIN);
    float voltage_adc = ((float)adcValue * ADC_REFERENCE) / ADC_RESOLUTION;
    float voltage_in = voltage_adc * (R1 + R2) / R2 + VOLT_OFFSET;

    String voltageStr = String(voltage_in, 2);
    queueSendMsgString(MSG_VOLTAGE, voltageStr.c_str());
    Serial.printf("Battery Voltage: %.2f V\n", voltage_in);

#if !(defined(ESP_ARDUINO_VERSION) && ESP_ARDUINO_VERSION >= ESP_ARDUINO_VERSION_VAL(3, 0, 0))
    esp_wifi_set_promiscuous(true);
    delay(100);
    esp_wifi_set_promiscuous(false);
    esp_wifi_set_ps(WIFI_PS_NONE);
#endif
    Serial.printf("update WiFi dB: %d\n", (int)g_rssi);
    queueSendMsgInt32(MSG_WIFIDB, g_rssi);

    if (0 != lastTimeOffsetSecs)
    {
      uint64_t devTimeSecs = millis() / 1000UL;
      Serial.print("Current Device Time: ");
      Serial.print((unsigned long)devTimeSecs);

      if ((devTimeSecs - lastTimeUpdateSecs) >= UPDATE_DEVICETIME)
      {
        queueSendMsgBool(MSG_GETDEVICETIME, true);
      }

      devTimeSecs = currentUnixTime();
      Serial.printf(" adjusted: %llu\n", (unsigned long long)devTimeSecs);
      queueSendMsgUInt64(MSG_DEVICETIME, devTimeSecs);
    }
    else
    {
      queueSendMsgBool(MSG_GETDEVICETIME, true);
    }

    lastCheckTime = currentTime;
  }
}

// ---------------- Door sensing ----------------
void checkManualDoorSwitch()
{
  int reading = manualDoorSwitch.read();
  if (reading == doorToggleSwitch) return;

  doorToggleSwitch = reading;
  Serial.println("Door switch toggled");

  if (doorOpen)
  {
    if (LOW != digitalRead(DOOR_CLOSED_PIN))
    {
      Serial.println("Manually close door");
      closeDoor = true;
    }
    else
    {
      Serial.println("Door already closed");
    }
  }
  else
  {
    if (LOW != digitalRead(DOOR_OPENED_PIN))
    {
      Serial.println("Manually open door");
      openDoor = true;
    }
    else
    {
      Serial.println("Door already open");
    }
  }
}

void checkDoorStateChange()
{
  int openedReading = doorOpenedSwitch.read();
  if (openedReading != doorOpenedLimit)
  {
    doorOpenedLimit = openedReading;
    printDoorState();
  }

  if (LOW == openedReading)
  {
    openDoorTriggered = false;

    if (hasValidTime())
    {
      uint64_t timeSecs = currentUnixTime();
      if (!closeDoorTriggered && epoch_hour_in_range(timeSecs, 1, 2))
      {
        Serial.println("Time close door");
        closeDoor = true;
        closeDoorTriggered = true;
      }
    }
  }

  int closedReading = doorClosedSwitch.read();
  if (closedReading != doorClosedLimit)
  {
    doorClosedLimit = closedReading;
    printDoorState();
  }

  if (LOW == closedReading)
  {
    closeDoorTriggered = false;

    if (hasValidTime())
    {
      uint64_t timeSecs = currentUnixTime();
      if (!openDoorTriggered && epoch_hour_in_range(timeSecs, 13, 14))
      {
        Serial.println("Time open door");
        openDoor = true;
        openDoorTriggered = true;
      }
    }
  }
}

// ---------------- Send with retries ----------------
static void noteSendFailure()
{
  nextSendAttemptMs = millis() + sendBackoffMs;
  uint32_t next = sendBackoffMs * 2;
  if (next > SEND_BACKOFF_MAX_MS) next = SEND_BACKOFF_MAX_MS;
  sendBackoffMs = next;
}

static void noteSendSuccess()
{
  sendFailCnt = 0;
  sendBackoffMs = SEND_BACKOFF_MIN_MS;
  nextSendAttemptMs = 0;
  lastServerContactMs = millis();
}

static bool sendAndWait(const uint8_t* buf, size_t len,
                        uint32_t timeoutMs = SEND_ATTEMPT_TIMEOUT_MS)
{
  for (uint8_t attempt = 0; attempt < SEND_ATTEMPTS; attempt++)
  {
    txState = 0;
    txWait = true;

    esp_err_t err = esp_now_send(foundServer.mac, buf, len);
    if (err != ESP_OK)
    {
      txWait = false;
      Serial.printf("esp_now_send failed: %s (0x%X)\n", esp_err_to_name(err), err);
      sendFailCnt++;
      delay(20);
      continue;
    }

    uint32_t start = millis();
    while (txState == 0 && (millis() - start) < timeoutMs)
    {
      drainRxRing();
      processQCommands(2);
      delay(5);
    }
    txWait = false;

    if (txState == 1) return true;

    sendFailCnt++;
    if (txState == 0)
    {
      Serial.println("TX timeout");
    }
    delay(20);
  }

  return false;
}

void sendQMessages(int max)
{
  if (!haveServer) return;
  if ((int32_t)(millis() - nextSendAttemptMs) < 0) return;
  if (sendMsgQ.size() == 0 && sendFailCnt == 0) return;

  // Probe with a tiny frame instead of replaying the whole queue into a dead peer.
  if (sendFailCnt > 0)
  {
    uint8_t regInfo[4] = {MSG_REGREQ, PROTOCOL_VERSION, 0, 0};
    if (!sendAndWait(regInfo, sizeof(regInfo)))
    {
      noteSendFailure();
      return;
    }
    noteSendSuccess();
  }

  int sendCnt = 0;
  while ((sendMsgQ.size() > 0) && (sendCnt < max))
  {
    MsgInfo info = sendMsgQ.front();

    if (!sendAndWait(info.buffer, info.bufferLen))
    {
      noteSendFailure();
      return; // leave queued, do not spin
    }

    if (info.bufferLen > 0)
    {
      free(info.buffer);
    }
    sendMsgQ.pop_front();
    sendCnt++;
    noteSendSuccess();
  }
}

void quietListenProbe()
{
  uint8_t ch = (lastServerChannel > 0) ? (uint8_t)lastServerChannel : SERVER_CHANNEL;
  discoverAck = false;
  lockChannel(ch);
  addPeer(WIFI_BROADCAST_ADDR, ch);

  if (sendRequest(WIFI_BROADCAST_ADDR))
  {
    waitForDiscover(200);
  }

  if (!(discoverAck && haveServer))
  {
    esp_now_del_peer(WIFI_BROADCAST_ADDR);
    haveServer = false;
  }

  radioArmedForCommands();
}

void checkForServerReconnect()
{
  uint32_t now = millis();

  if (haveServer)
  {
    bool timedOut = (lastServerContactMs != 0) &&
                    ((now - lastServerContactMs) > MAX_SERVER_TIMEOUT);

    if (((sendFailCnt > MAX_SEND_FAIL_CNT) || timedOut) &&
        ((now - lastFullSweepMs) >= FULL_SWEEP_INTERVAL))
    {
      Serial.println("Bridge not responding. Channel sweep.");
      lastFullSweepMs = now;

      if (discoverBridges(0))
      {
        Serial.println("Bridge found.");
        noteSendSuccess();
      }
      else
      {
        Serial.println("Sweep found nothing. Still listening.");
      }
      radioArmedForCommands();
    }
    return;
  }

  if ((now - lastFullSweepMs) >= FULL_SWEEP_INTERVAL)
  {
    Serial.println("No bridge. Channel sweep.");
    lastFullSweepMs = now;

    if (discoverBridges(0))
    {
      Serial.println("Bridge found.");
      noteSendSuccess();
      listenBackoffMs = LISTEN_PROBE_MIN_MS;
    }
    radioArmedForCommands();
    return;
  }

  if ((int32_t)(now - nextListenProbeMs) >= 0)
  {
    Serial.println("Quiet bridge probe");
    quietListenProbe();

    nextListenProbeMs = millis() + listenBackoffMs;
    uint32_t next = listenBackoffMs * 2;
    if (next > LISTEN_PROBE_MAX_MS) next = LISTEN_PROBE_MAX_MS;
    listenBackoffMs = next;

    if (haveServer)
    {
      noteSendSuccess();
      listenBackoffMs = LISTEN_PROBE_MIN_MS;
    }
  }
}

// ---------------- Main loop ----------------
void loop()
{
  // 1) Move frames out of the RX ring before anything can block.
  drainRxRing();

  // 2) Commands first so a remote open/relay is not stuck behind radio work.
  processQCommands(4);

  checkForServerReconnect();

  checkDoorStateChange();
  checkManualDoorSwitch();

  if (closeDoor)
  {
    closeDoor = false;
    runMotorClose();
  }
  else if (openDoor)
  {
    openDoor = false;
    runMotorOpen();
  }

  updateStatus();
  sendQMessages(4);
  processQCommands(4);

  delay(20);
}