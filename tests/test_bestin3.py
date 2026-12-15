"""Offline test: BESTIN 3.0 (IHN-1010I) gas line and light line, replayed from real logs.

The logs are not in the repository. Set the BESTIN3_LOG_DIR environment variable
to the log folder; the test is skipped if it is unset or the folder is absent.
They were captured with an EW11 on one home's wallpad in March-April 2026 (and
10 s on 2026-12-14). What the owner did during each capture is written down in
that home's notes; the expected states below follow those notes:

- 2026-03-30_gas-cooktop: gas closed + cooktop off -> gas open, cooktop on (physical
  switches) -> gas closed, cooktop off.
- 2026-04-01_gas-and-fan: the same gas/cooktop sequence. SmartThings showed both
  reversed at the start (on while actually closed); here they must read closed/off.
  Ventilation on -> off -> on (physical switch).
- 2026-03-30_fan: ventilation on -> off -> on from the wallpad (its 0x21 commands are
  in the log).
- 2026-03-28_gas-line: the wallpad switches the cooktop off (02 31 08 12 ...).
- 2026-12-14_live: gas closed, cooktop on, ventilation on.
- 2026-12-14_fan-speed: ventilation on at 약풍; the owner changed the speed on the
  wallpad 미풍 -> 약풍 -> 강풍 -> 약풍 (its 02 61 09 21 .. 40 commands are in the log).

Every byte goes through the real framer (hub.py) and the real controller.py.
Run: python tests/test_bestin3.py
"""

import asyncio
import enum
import importlib.util
import logging
import os
import re
import sys
import types

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = os.path.join(ROOT, "custom_components", "bestin")
# 로그는 저장소에 넣지 않아요. BESTIN3_LOG_DIR 환경변수 폴더에서 읽고, 없으면 건너뛰어요.
# The logs are not in the repository: read from BESTIN3_LOG_DIR, skip if unset or absent.
LOGS = os.environ.get("BESTIN3_LOG_DIR", "")
if not LOGS or not os.path.isdir(LOGS):
    reason = f"not found: {LOGS}" if LOGS else "not set"
    print(f"SKIP: BESTIN 3.0 log folder {reason} (set BESTIN3_LOG_DIR)")
    sys.exit(0)


class _Platform(enum.Enum):
    BINARY_SENSOR = "binary_sensor"
    CLIMATE = "climate"
    FAN = "fan"
    LIGHT = "light"
    SENSOR = "sensor"
    SWITCH = "switch"
    BUTTON = "button"
    EVENT = "event"
    LOCK = "lock"
    ALARM_CONTROL_PANEL = "alarm_control_panel"


class _Placeholder(str):
    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return _Placeholder(f"{self}.{name}")


class _Stub(types.ModuleType):
    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return _Placeholder(name)


def _module(name, **attrs):
    mod = _Stub(name)
    mod.__dict__.update(attrs)
    sys.modules[name] = mod
    return mod


class _Entity:
    def __init__(self, *args, **kwargs):
        pass


class _BestinDevice:
    def __init__(self, device, hub):
        self._device_info = device.info
        self.hub = hub
        self.sent = []

    async def enqueue_command(self, data=None, **kwargs):
        self.sent.append((data, kwargs))


class _ColorMode(str, enum.Enum):
    BRIGHTNESS = "brightness"
    COLOR_TEMP = "color_temp"


class _ServiceValidationError(Exception):
    def __init__(self, *args, translation_domain=None, translation_key=None, **kwargs):
        super().__init__(translation_key)
        self.translation_key = translation_key


class _FanEntityFeature(enum.IntFlag):
    SET_SPEED = 1
    PRESET_MODE = 8
    TURN_OFF = 16
    TURN_ON = 32


for name in (
    "homeassistant",
    "homeassistant.components",
    "homeassistant.config_entries",
    "homeassistant.helpers",
    "homeassistant.helpers.dispatcher",
    "homeassistant.helpers.entity_platform",
    "homeassistant.helpers.event",
    "homeassistant.helpers.restore_state",
    "serial_asyncio_fast",
):
    _module(name)
_module(
    "homeassistant.components.fan",
    DOMAIN="fan",
    SERVICE_SET_PERCENTAGE="set_percentage",
    ATTR_PRESET_MODE="preset_mode",
    ATTR_PRESET_MODES="preset_modes",
    FanEntity=_Entity,
    FanEntityFeature=_FanEntityFeature,
)
_module("homeassistant.util")


def _to_percentage(items, item):
    return (items.index(item) + 1) * 100 // len(items)


def _from_percentage(items, percentage):
    for offset, item in enumerate(items, start=1):
        if percentage <= offset * 100 // len(items):
            return item
    return items[-1]


_module("homeassistant.util.percentage", ordered_list_item_to_percentage=_to_percentage,
        percentage_to_ordered_list_item=_from_percentage)
_module("homeassistant.exceptions", ServiceValidationError=_ServiceValidationError)
_module("homeassistant.components.switch", DOMAIN="switch", SwitchEntity=_Entity)
_module(
    "homeassistant.components.climate.const",
    SERVICE_SET_TEMPERATURE="set_temperature",
    ATTR_HVAC_MODE="hvac_mode",
    ATTR_PRESET_MODE="preset_mode",
    ATTR_PRESET_MODES="preset_modes",
    ATTR_CURRENT_TEMPERATURE="current_temperature",
    ATTR_HVAC_ACTION="hvac_action",
    HVACAction=types.SimpleNamespace(HEATING="heating", IDLE="idle", OFF="off"),
    HVACMode=types.SimpleNamespace(HEAT="heat", OFF="off"),
)
_module("homeassistant.components.light", ColorMode=_ColorMode)
_module(
    "homeassistant.const",
    Platform=_Platform,
    ATTR_STATE="state",
    WIND_SPEED="wind_speed",
    CONF_PORT="port",
    CONF_USERNAME="username",
    STATE_ON="on",
    STATE_OFF="off",
    EVENT_HOMEASSISTANT_STOP="stop",
)
_module("homeassistant.core", callback=lambda f: f, HomeAssistant=object, State=object, Event=object)
sys.modules["homeassistant.helpers.restore_state"].RestoreEntity = type("RestoreEntity", (), {})
_module("homeassistant.helpers.device_registry")
_module("homeassistant.helpers.entity_registry")

pkg = types.ModuleType("bst3")
pkg.__path__ = [REPO]
sys.modules["bst3"] = pkg
_module("bst3.device", BestinDevice=_BestinDevice)
_module("bst3.center", BestinCenterAPI=object)
_module("bst3.iparkapp", BestinIparkAppAPI=object)
_module("bst3.notify")


def _load(name):
    alias = f"bst3.{name}"
    spec = importlib.util.spec_from_file_location(alias, f"{REPO}/{name}.py")
    mod = importlib.util.module_from_spec(spec)
    mod.__package__ = "bst3"
    sys.modules[alias] = mod
    spec.loader.exec_module(mod)
    return mod


const = _load("const")
_load("iparkapp_const")
_load("errors")
_load("until")
controller = _load("controller")
hub_module = _load("hub")
switch = _load("switch")
fan = _load("fan")
# The framer logs the end of each replayed log as a socket error.
logging.disable(logging.ERROR)

failures = []


def check(name, got, want):
    ok = got == want
    print(f"{'ok  ' if ok else 'FAIL'} {name}: got={got!r} want={want!r}")
    if not ok:
        failures.append(name)


def log_bytes(name):
    """The hex dump as one byte stream (some lines run bytes together: '9A02')."""
    with open(os.path.join(LOGS, name), encoding="utf-8") as f:
        text = f.read()
    runs = [r for r in re.findall(r"[0-9A-Fa-f]+", text) if len(r) % 2 == 0]
    return bytes.fromhex("".join(runs))


class _Writer:
    closed = False

    def is_closing(self):
        return self.closed

    def close(self):
        self.closed = True

    async def wait_closed(self):
        pass


async def frame(data: bytes) -> list[bytes]:
    """Split a byte stream with the integration's own framer (hub.py)."""
    cm = hub_module.ConnectionManager("10.0.0.1:8899")
    cm.reader = asyncio.StreamReader()
    cm.reader.feed_data(data)
    cm.reader.feed_eof()
    cm.writer = _Writer()
    out = []
    while True:
        try:
            packet = await cm._receive_socket()
        except OSError:
            break
        if not packet:
            break
        out.append(bytes(packet))
    return out


def new_controller(gateway_type="General"):
    ctrl = object.__new__(controller.BestinController)
    ctrl.gateway_type = gateway_type
    ctrl.hub_id = "hub"
    ctrl.devices = {}
    ctrl.entity_groups = {}
    ctrl.timestamp = 0
    ctrl.add_device_callback = lambda signal, device: None
    return ctrl


def replay(name):
    """Replay a log; return (frames, controller, state changes per device id)."""
    packets = asyncio.run(frame(log_bytes(name)))
    ctrl = new_controller()
    changes: dict[str, list] = {}
    unhandled = set()
    for packet in packets:
        if not ctrl.verify_checksum(packet):
            unhandled.add(("bad checksum", packet.hex(" ")))
            continue
        if not ctrl.handle_device_packet(packet):
            unhandled.add((f"{packet[1]:02X}/{len(packet)}/{packet[3]:02X}", ""))
        for device_id, device in ctrl.devices.items():
            seq = changes.setdefault(device_id, [])
            state = device.info.state
            if isinstance(state, dict):
                state = state.get("state")
            if not seq or seq[-1] != state:
                seq.append(state)
    return packets, ctrl, changes, unhandled


FAN_SPEED_LOG = "2026-12-14_fan-speed_capture.txt"

# 1. Framing: every frame in every gas-line log comes out whole, with a good checksum.
#    (0x61 used to be read as 10 bytes, which broke every 3.0 ventilation frame.)
EXPECTED_FRAMES = {
    "2026-03-28_gas-line_bestin3.0_log.txt": 778,
    "2026-03-30_3_gas-cooktop_log_gas.txt": 446,
    "2026-03-30_4_fan_log.txt": 112,
    "2026-04-01_2_gas-and-fan_log.txt": 974,
    "2026-12-14_live_gas-line_10s.txt": 120,
}
for name, count in EXPECTED_FRAMES.items():
    packets = asyncio.run(frame(log_bytes(name)))
    good = [p for p in packets if new_controller().verify_checksum(p)]
    check(f"{name}: frames with a good checksum", len(good), count)
# The fan-speed capture (about 7 minutes) is checked as "every frame whole", not a count.
packets = asyncio.run(frame(log_bytes(FAN_SPEED_LOG)))
check(f"{FAN_SPEED_LOG}: every frame has a good checksum",
      (len(packets) > 2000, [p.hex(" ") for p in packets if not new_controller().verify_checksum(p)]),
      (True, []))

# 2. Gas valve and cooktop. True = open/on.
_, _, ch, unhandled = replay("2026-03-30_3_gas-cooktop_log_gas.txt")
check("03-30 gas: closed -> open -> closed", ch["bestin_gas_0"], [False, True, False])
check("03-30 cooktop: off -> on -> off", ch["bestin_cooktop_0"], [False, True, False])
check("03-30 every frame handled", sorted(unhandled), [])

_, ctrl_0401, ch, unhandled = replay("2026-04-01_2_gas-and-fan_log.txt")
check("04-01 starts closed/off (SmartThings showed it reversed)",
      (ch["bestin_gas_0"][0], ch["bestin_cooktop_0"][0]), (False, False))
check("04-01 gas: closed -> open -> closed", ch["bestin_gas_0"], [False, True, False])
check("04-01 cooktop: off -> on -> off", ch["bestin_cooktop_0"], [False, True, False])
check("04-01 ventilation: on -> off -> on", ch["bestin_fan_0"], [True, False, True])
check("04-01 every frame handled", sorted(unhandled), [])

_, _, ch, unhandled = replay("2026-03-30_4_fan_log.txt")
check("03-30 ventilation: on -> off -> on (wallpad commands)", ch["bestin_fan_0"], [True, False, True])
check("03-30 fan log every frame handled", sorted(unhandled), [])

_, ctrl_0328, ch, unhandled = replay("2026-03-28_gas-line_bestin3.0_log.txt")
check("03-28 cooktop switched off by the wallpad", ch["bestin_cooktop_0"], [True, False])
check("03-28 gas stays closed", ch["bestin_gas_0"], [False])
# 28/14/12 is the wallpad's heating command (its 28/16/92 reply is read as before); heating
# is not part of this change.
check("03-28 only the wallpad's heating command left unhandled", sorted(unhandled), [("28/14/12", "")])

_, ctrl_live, ch, _ = replay("2026-12-14_live_gas-line_10s.txt")
check("12-14 live: gas closed, cooktop on, ventilation on",
      (ch["bestin_gas_0"], ch["bestin_cooktop_0"], ch["bestin_fan_0"]), ([False], [True], [True]))
check("12-14 live: thermostats still parsed",
      sorted(k for k in ctrl_live.devices if k.startswith("bestin_thermostat")),
      ["bestin_thermostat_1", "bestin_thermostat_2", "bestin_thermostat_3", "bestin_thermostat_4"])
check("entities: gas valve and cooktop are switches, ventilation a fan",
      {k: d.domain for k, d in ctrl_live.devices.items() if not k.startswith("bestin_thermostat")},
      {"bestin_gas_0": "switch", "bestin_cooktop_0": "switch", "bestin_fan_0": "fan"})
check("3.0 format remembered", (ctrl_live.v3_gas, ctrl_live.v3_fan), (True, True))

# 2b. Ventilation speed (2026-12-14): on at 약풍, then 미풍 -> 약풍 -> 강풍 -> 약풍 on the wallpad.
def replay_speed(name):
    packets = asyncio.run(frame(log_bytes(name)))
    ctrl = new_controller()
    speeds, unhandled = [], set()
    for packet in packets:
        if not ctrl.verify_checksum(packet):
            unhandled.add(("bad checksum", packet.hex(" ")))
            continue
        if not ctrl.handle_device_packet(packet):
            unhandled.add((f"{packet[1]:02X}/{len(packet)}/{packet[3]:02X}", ""))
        device = ctrl.devices.get("bestin_fan_0")
        if device is not None:
            state = device.info.state
            now = (state["state"], state["wind_speed"])
            if not speeds or speeds[-1] != now:
                speeds.append(now)
    return ctrl, speeds, unhandled

ctrl_speed, speeds, unhandled = replay_speed(FAN_SPEED_LOG)
check("12-14 fan speed: 2 -> 1 -> 2 -> 3 -> 2 (low=1, mid=2, high=3), on throughout",
      speeds, [(True, 2), (True, 1), (True, 2), (True, 3), (True, 2)])
check("12-14 fan speed log every frame handled", sorted(unhandled), [])
check("12-14 fan speed list", ctrl_speed.devices["bestin_fan_0"].info.state["speed_list"], [1, 2, 3])
_, ctrl_off, _, _ = replay("2026-03-30_4_fan_log.txt")
check("03-30 fan log ends on; speed read from byte 8",
      ctrl_off.devices["bestin_fan_0"].info.state["wind_speed"], 2)
off_frame = bytes.fromhex("02610ea12d02000000000000 00ed".replace(" ", ""))
check("off frame: speed 0", controller.BestinController.parse_fan_speed_v3(off_frame), 0)

# 3. Light line: 02 51 06 11 poll, 02 51 0A 91 reply (5 lights, bit mask).
_, ctrl_l, ch, unhandled = replay("2026-03-24_3_light-line_bestin3.0_log_3.txt")
check("light line: five lights, all off",
      {k: v for k, v in ch.items()}, {f"bestin_light_1_{i}": [False] for i in range(5)})
check("light line every frame handled", sorted(unhandled), [])
check("light room 1 uses the 3.0 format", ctrl_l.v3_light_rooms, frozenset({1}))
# Status frames seen in SmartThings' log (2026-03-30) after it switched lights 3 and 4 on,
# and after it sent 0x0A for the fifth light (lights 2 and 4 came on).
for hexpkt, want in (
    ("02510a91" "00" "05" "04" "02" "00" "00", {"2"}),
    ("02510a91" "00" "05" "08" "02" "00" "00", {"3"}),
    ("02510a91" "00" "05" "0a" "02" "00" "00", {"1", "3"}),
):
    pkt = bytearray.fromhex(hexpkt)
    pkt[-1] = ctrl_l.calculate_checksum(pkt)
    parsed = ctrl_l.parse_light_v3(pkt)
    check(f"light status {hexpkt[10:14]}", {k for k, v in parsed[1].items() if v}, want)

# 4. Commands. The made packet must equal what the wallpad (or SmartThings) put on the bus.
ctrl_0328.timestamp = 0x9B
check("cooktop off == wallpad's 02 31 08 12 9b 02 01 af",
      bytes(ctrl_0328.make_cooktop_packet(0x9B, 0, 0, None, False)).hex(" "), "02 31 08 12 9b 02 01 af")
check("cooktop on is never built", ctrl_0328.make_cooktop_packet(0x9B, 0, 0, None, True), None)
gas_close = ctrl_0328.make_gas_packet(0x9B, 0, 0, None, False)
check("gas close: same layout, item 01", bytes(gas_close).hex(" ")[:20], "02 31 08 12 9b 01 01")
check("gas close checksum", ctrl_0328.verify_checksum(gas_close), True)
check("gas open is never built", ctrl_0328.make_gas_packet(0x9B, 0, 0, None, True), None)

_, ctrl_fan, _, _ = replay("2026-03-30_4_fan_log.txt")
check("fan off == wallpad's 02 61 09 21 2d 01 00 02 84",
      bytes(ctrl_fan.make_fan_packet(0x2D, 0, 0, None, False)).hex(" "), "02 61 09 21 2d 01 00 02 84")
check("fan on == wallpad's 02 61 09 21 43 01 00 01 17",
      bytes(ctrl_fan.make_fan_packet(0x43, 0, 0, None, True)).hex(" "), "02 61 09 21 43 01 00 01 17")
for seq, speed, wallpad in ((0x52, 1, "02 61 09 21 52 40 00 01 45"),
                            (0x61, 2, "02 61 09 21 61 40 00 02 77"),
                            (0x74, 3, "02 61 09 21 74 40 00 03 65"),
                            (0x86, 2, "02 61 09 21 86 40 00 02 9c")):
    check(f"fan speed {speed} == wallpad's {wallpad}",
          bytes(ctrl_fan.make_fan_packet(seq, 0, 0, "set_percentage", speed)).hex(" "), wallpad)
check("fan speed outside 1-3 is not built", ctrl_fan.make_fan_packet(0x43, 0, 0, "set_percentage", 4), None)
check("fan preset is not built on 3.0", ctrl_fan.make_fan_packet(0x43, 0, 0, "preset_mode", True), None)

check("light 3 on == SmartThings' 02 51 0a 12 91 01 04 00 00 e9 (it worked)",
      bytes(ctrl_l.make_light_packet(0x91, 1, 2, None, True)).hex(), "02510a129101040000e9")
check("light 1 off == SmartThings' 02 51 0a 12 91 00 01 00 00 e3",
      bytes(ctrl_l.make_light_packet(0x91, 1, 0, None, False)).hex(), "02510a129100010000e3")
check("fifth light is bit 4 (0x10), not AIO's 0x0A",
      ctrl_l.make_light_packet(0x91, 1, 4, None, True)[6], 0x10)

# 5. Replies. The real reply frames from the logs are accepted as the ACK.
def acked(ctrl, command, reply_hex):
    queue = {"command_packet": command, "acknowledgment": None, "v3": True}
    ctrl.validate_response(bytes.fromhex(reply_hex), queue)
    return queue["acknowledgment"] is not None

check("cooktop ACK: 02 31 09 92 9b ...", acked(ctrl_0328, bytes.fromhex("0231081 29b0201af".replace(" ", "")),
                                               "02310992 9b020100 39".replace(" ", "")), True)
check("fan ACK: 02 61 0e a1 2d ...", acked(ctrl_fan, bytes.fromhex("02610921 2d010002 84".replace(" ", "")),
                                           "02610ea12d02000000000000 00ed".replace(" ", "")), True)
check("fan speed ACK: 02 61 0e a1 74 ... 03 (wallpad's reply)",
      acked(ctrl_fan, bytes.fromhex("0261092174400003 65".replace(" ", "")),
            "02610ea17401010003000000 00cb".replace(" ", "")), True)
check("fan speed ACK from a status frame at that speed",
      acked(ctrl_fan, bytes.fromhex("026109217440000365"), "02610e91760101000300000000 95".replace(" ", "")), True)
check("no fan speed ACK while the status still shows another speed",
      acked(ctrl_fan, bytes.fromhex("026109217440000365"), "02610e916501010002000000 00a7".replace(" ", "")), False)
check("fan ACK not taken from another sequence", acked(ctrl_fan, bytes.fromhex("026109212d01000284"),
                                                       "02610e912e0100000200000000" "00"), False)
light_on = bytes(ctrl_l.make_light_packet(0x91, 1, 2, None, True))
on_status = bytearray.fromhex("02510a91920504020000")
on_status[-1] = ctrl_l.calculate_checksum(on_status)
check("light ACK from a status frame showing the light on", acked(ctrl_l, light_on, on_status.hex()), True)
off_status = bytearray.fromhex("02510a91920500020000")
off_status[-1] = ctrl_l.calculate_checksum(off_status)
check("no light ACK while it still reads off", acked(ctrl_l, light_on, off_status.hex()), False)


# 5b. The fan entity on a 3.0 bus: three speeds as percentages.
async def fan_cases():
    results = {}
    for power in (True, False):
        ctrl = new_controller()
        ctrl.v3_fan = True
        ctrl.set_device("fan_0", {"state": power, "wind_speed": 2 if power else 0, "speed_list": [1, 2, 3]})
        entity = fan.BestinFan(ctrl.devices["bestin_fan_0"], types.SimpleNamespace(api=ctrl))
        results[power] = entity
        if power:
            results["features"] = entity.supported_features
            results["percentage"] = entity.percentage
            results["count"] = entity.speed_count
            for pct in (33, 66, 100):
                await entity.async_set_percentage(pct)
        else:
            results["off percentage"] = entity.percentage
            await entity.async_set_percentage(100)
            await entity.async_turn_on(percentage=33)
    return results

got = asyncio.run(fan_cases())
check("3.0 fan supports speeds, no presets",
      (bool(got["features"] & _FanEntityFeature.SET_SPEED), bool(got["features"] & _FanEntityFeature.PRESET_MODE)),
      (True, False))
check("3.0 fan speed 2 reads 66 %, 3 speeds", (got["percentage"], got["count"]), (66, 3))
check("3.0 fan off reads 0 %", got["off percentage"], 0)
check("3.0 fan on: 33/66/100 % send speeds 1/2/3", got[True].sent,
      [(None, {"set_percentage": 1}), (None, {"set_percentage": 2}), (None, {"set_percentage": 3})])
check("3.0 fan off: turn on, then the speed", got[False].sent,
      [(True, {}), (None, {"set_percentage": 3}), (True, {}), (None, {"set_percentage": 1})])

# 5c. HA's FanEntity.state_attributes reads preset_mode whenever SET_SPEED is supported
#     (homeassistant/components/fan/entity.py). v1.5.2 raised KeyError: 'preset_mode' on
#     the 3.0 state dict, so the ventilation entity could not be added.
def ha_state_attributes(entity):
    features = entity.supported_features
    data = {}
    if features & _FanEntityFeature.SET_SPEED:
        data["percentage"] = entity.percentage
        data["percentage_step"] = 100 / entity.speed_count
    if features & (_FanEntityFeature.SET_SPEED | _FanEntityFeature.PRESET_MODE):
        data["preset_mode"] = entity.preset_mode
    if features & _FanEntityFeature.PRESET_MODE:
        data["preset_modes"] = entity.preset_modes
    return data


def fan_attributes(ctrl):
    entity = fan.BestinFan(ctrl.devices["bestin_fan_0"], types.SimpleNamespace(api=ctrl))
    try:
        return ha_state_attributes(entity)
    except Exception as ex:  # noqa: BLE001 - the regression is any exception here
        return f"{type(ex).__name__}: {ex}"

check("3.0 fan (12-14 capture state): HA state_attributes without error",
      fan_attributes(ctrl_speed), {"percentage": 66, "percentage_step": 100 / 3, "preset_mode": None})

# 6. A refused command (gas open) leaves the queue instead of being retried forever.
async def refused():
    ctrl = new_controller()
    ctrl.v3_gas = True
    ctrl.queue = controller.AsyncQueue()
    sent = []

    async def send_data(packet):
        sent.append(packet)

    ctrl.send_data = send_data
    item = {"device_type": "gas", "timestamp": 1, "room_id": 0, "pos_id": 0, "sub_type": None,
            "value": True, "send_retry": 1, "command_packet": None, "acknowledgment": None}
    await ctrl.queue.put(item)
    await ctrl.handle_packet_queue(item)
    return sent, await ctrl.queue.size()

check("gas open: nothing sent, dropped from the queue", asyncio.run(refused()), ([], 0))


# 7. The switch refuses to open the 3.0 gas valve or switch the cooktop on.
async def switch_cases():
    results = {}
    for device_id in ("bestin_gas_0", "bestin_cooktop_0"):
        device = ctrl_live.devices[device_id]
        hub = types.SimpleNamespace(api=ctrl_live)
        entity = switch.BestinSwitch(device, hub)
        try:
            await entity.async_turn_on()
            results[device_id] = ("sent", list(entity.sent))
        except _ServiceValidationError as ex:
            results[device_id] = ("refused", ex.translation_key, list(entity.sent))
        await entity.async_turn_off()
        results[device_id + " off"] = list(entity.sent)
    return results

got = asyncio.run(switch_cases())
check("3.0 gas valve: turn on refused", got["bestin_gas_0"], ("refused", "gas_close_only", []))
check("3.0 cooktop: turn on refused", got["bestin_cooktop_0"], ("refused", "gas_close_only", []))
check("3.0 gas valve: turn off sends close", got["bestin_gas_0 off"], [(False, {})])


async def legacy_gas_switch():
    ctrl = new_controller()  # a 1.0 bus: no 3.0 frame seen
    ctrl.set_device("gas_0", True)
    entity = switch.BestinSwitch(ctrl.devices["bestin_gas_0"], types.SimpleNamespace(api=ctrl))
    await entity.async_turn_on()
    return entity.sent

check("1.0 gas switch keeps its old behaviour", asyncio.run(legacy_gas_switch()), [(True, {})])

# 8. 1.0/2.0 frames keep their old framing and parsing.
legacy = [
    bytes.fromhex("02610080000000000000"),  # 1.0 ventilation request, fixed 10 bytes
    bytes.fromhex("02618080010200000000"),  # 1.0 ventilation reply
    bytes.fromhex("02610103010101000000"),  # 1.0 ventilation command
    bytes.fromhex("02310009000000000042"),  # 1.0 gas
]
framed = asyncio.run(frame(b"".join(legacy) + bytes.fromhex("02281091000101170100f800000000ff")))
check("1.0 0x61/0x31 frames still 10 bytes", [len(p) for p in framed], [10, 10, 10, 10, 16])
ctrl_old = new_controller()
fan_reply = bytearray.fromhex("02618007001103000000")
fan_reply[-1] = ctrl_old.calculate_checksum(fan_reply)
ctrl_old.handle_device_packet(fan_reply)
state = ctrl_old.devices["bestin_fan_0"].info.state
check("1.0 fan reply still parsed the old way",
      (state["state"], state["wind_speed"], state["preset_mode"]), (True, 3, "natural_ventilation"))
check("1.0 fan: preset_mode still read from the state",
      fan_attributes(ctrl_old)["preset_mode"], "natural_ventilation")
check("1.0 fan command unchanged",
      bytes(ctrl_old.make_fan_packet(5, 0, 0, None, True)).hex(" "), "02 61 01 05 00 01 01 00 00 67")
check("1.0 gas command unchanged",
      bytes(ctrl_old.make_gas_packet(5, 0, 0, None, False)).hex(" "), "02 31 02 05 00 00 00 00 00 38")
check("1.0 bus does not switch to the 3.0 format", (ctrl_old.v3_gas, ctrl_old.v3_fan), (False, False))
ctrl_gen2 = new_controller("Gen2")
live_gas = [p for p in asyncio.run(frame(log_bytes("2026-12-14_live_gas-line_10s.txt"))) if p[1] == 0x31]
for p in live_gas:
    ctrl_gen2.handle_device_packet(bytearray(p))
check("3.0 parsing only on General buses", (ctrl_gen2.v3_gas, list(ctrl_gen2.devices)), (False, []))

print()
print("FAILURES:", failures if failures else "none")
sys.exit(1 if failures else 0)
