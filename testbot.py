#!/usr/bin/env python3
"""Self-healing multichannel MeshCore responder; targets meshcore==2.3.24."""
import argparse
import asyncio
import json
import logging
import math
import os
import signal
import socket
import time
from collections import Counter, OrderedDict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from string import Formatter
from importlib.metadata import version


# Set via config.json; no legacy single-channel environment overrides.
DEFAULT_CONFIG = Path(__file__).resolve().with_name("config.json")
DEFAULT_REPLY = "@[{sender}] RX OK | SNR:{snr} | RSSI:{rssi} | Hops:{hops} | {time}"
REPLY_FIELDS = {"sender", "snr", "rssi", "hops", "time", "channel", "bot_name"}
MAX_REPLY_BYTES = 140
POLL_INTERVAL = 2.0
HEALTH_INTERVAL = 30.0
STATS_INTERVAL = 60.0
COMMAND_TIMEOUT = 8.0       # Library timeout; outer timeout below is slightly longer.
CONNECT_TIMEOUT = 35.0
CLEANUP_TIMEOUT = 8.0
RECONNECT_MIN = 2.0
RECONNECT_MAX = 30.0
MAX_FAILED_SESSIONS = 5     # Escalate to a clean process restart.
DEDUP_TTL = 300.0
CACHE_LIMIT = 2000
MAX_DRAIN = 32              # Yield briefly during a continuously busy queue.
log = logging.getLogger("testbot")


class SessionError(RuntimeError):
    """A session is no longer trustworthy; discard it."""


class ConfigError(RuntimeError):
    """A configuration problem that must not lead to transmitting elsewhere."""


@dataclass(frozen=True)
class Channel:
    index: int
    name: str
    enabled: bool
    listen_only: bool
    triggers: frozenset
    max_hops: int
    user_cooldown: float
    channel_cooldown: float
    log_messages: bool
    response_template: str


@dataclass(frozen=True)
class Config:
    serial_port: str
    baud: int
    bot_name: str
    bot_wide_cooldown: float
    debug: bool
    channels: dict


def normalize(text):
    return " ".join(text.casefold().split())


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ConfigError(f"Duplicate JSON key: {key!r}")
        result[key] = value
    return result


def fields(obj, required, optional, where):
    if not isinstance(obj, dict):
        raise ConfigError(f"{where} must be an object")
    missing = required - obj.keys()
    extra = obj.keys() - required - optional
    if missing or extra:
        raise ConfigError(f"{where}: missing={sorted(missing)} unknown={sorted(extra)}")


def boolean(obj, key, default=False):
    value = obj.get(key, default)
    if type(value) is not bool:
        raise ConfigError(f"{key} must be true or false")
    return value


def integer(obj, key, low, high):
    value = obj[key]
    if type(value) is not int or not low <= value <= high:
        raise ConfigError(f"{key} must be an integer from {low} to {high}")
    return value


def duration(obj, key):
    value = obj[key]
    if type(value) not in (float, int) or not 0 <= value <= 86400:
        raise ConfigError(f"{key} must be a number from 0 to 86400 seconds")
    return float(value)


def string(obj, key):
    value = obj[key]
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ConfigError(f"{key} must be a nonempty string without surrounding whitespace")
    return value


def validate_template(template):
    try:
        for _, field, spec, conversion in Formatter().parse(template):
            if field is not None and (field not in REPLY_FIELDS or spec or conversion):
                raise ConfigError(f"Unsupported response field: {field!r}")
    except ValueError as exc:
        raise ConfigError(f"Invalid response_template: {exc}") from exc


def load_config(path):
    try:
        with open(path, encoding="utf-8") as f:
            raw = json.load(f, object_pairs_hook=unique_object)
    except (OSError, ValueError) as exc:
        raise ConfigError(f"Cannot read {path}: {exc}") from exc
    fields(raw, {"serial_port", "baud", "bot_name", "bot_wide_cooldown", "channels"},
           {"debug"}, "config")
    if not isinstance(raw["channels"], list) or not raw["channels"]:
        raise ConfigError("channels must be a nonempty array")
    channels = {}
    for i, entry in enumerate(raw["channels"]):
        fields(entry, {"index", "name", "enabled", "listen_only", "triggers",
                       "max_hops", "user_cooldown", "channel_cooldown"},
               {"log_messages", "response_template"}, f"channels[{i}]")
        index = integer(entry, "index", 0, 255)
        if index in channels:
            raise ConfigError(f"Duplicate channel index {index}")
        name = string(entry, "name")
        if not isinstance(entry["triggers"], list) or any(
                not isinstance(t, str) or not normalize(t) for t in entry["triggers"]):
            raise ConfigError(f"{name}: triggers must be a list of nonempty strings")
        enabled = boolean(entry, "enabled")
        listen = boolean(entry, "listen_only")
        triggers = frozenset(normalize(t) for t in entry["triggers"])
        if enabled and not listen and not triggers:
            raise ConfigError(f"{name}: reply-enabled channel must have triggers")
        template = entry.get("response_template", DEFAULT_REPLY)
        if not isinstance(template, str) or not template.strip():
            raise ConfigError(f"{name}: response_template must be a nonempty string")
        validate_template(template)
        channels[index] = Channel(index, name, enabled, listen, triggers,
                                  integer(entry, "max_hops", 0, 14),
                                  duration(entry, "user_cooldown"),
                                  duration(entry, "channel_cooldown"),
                                  boolean(entry, "log_messages", True), template)
    if not any(c.enabled for c in channels.values()):
        raise ConfigError("Enable at least one channel")
    return Config(string(raw, "serial_port"), integer(raw, "baud", 1, 4000000),
                  string(raw, "bot_name"), duration(raw, "bot_wide_cooldown"),
                  boolean(raw, "debug"), channels)


def notify(message):
    """Send systemd sd_notify without a third-party Python dependency."""
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return
    if address.startswith("@"):
        address = "\0" + address[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.setblocking(False)
            sock.sendto(message.encode(), address)
    except OSError:
        log.debug("systemd notification failed", exc_info=True)


def heartbeat():
    notify("WATCHDOG=1")


async def pause(stop, seconds):
    """Interruptible sleep, used for polling and recovery."""
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        pass


def get_hops(msg):
    # meshcore 2.3.24 has ALREADY stripped the high hash-mode bits.
    # 255 is a direct-message sentinel, not a valid channel hop count.
    mode = msg.get("path_hash_mode")
    if mode is not None and (type(mode) is not int or not 0 <= mode <= 2):
        return None
    n = msg.get("path_len")
    return n if type(n) is int and 0 <= n <= 63 else None


def metric(msg, key, decimals, unit):
    value = msg.get(key, msg.get(key.lower()))
    if isinstance(value, bool) or not isinstance(value, (float, int)):
        return "N/A"
    if not math.isfinite(value):
        return "N/A"
    return f"{value:.{decimals}f}{unit}"


async def command(label, awaitable, expected, stats):
    """One command at a time; never replay a potentially transmitted reply."""
    try:
        event = await asyncio.wait_for(awaitable, COMMAND_TIMEOUT + 2)
    except Exception as exc:
        stats["command_failures"] += 1
        raise SessionError(f"{label}: {exc!r}") from exc
    if event is None or event.type not in expected:
        stats["command_failures"] += 1
        kind = getattr(event, "type", None)
        # Avoid logging an entire event payload, which may contain a channel key.
        reason = (event.payload or {}).get("reason") if kind == EventType.ERROR else None
        raise SessionError(f"{label}: unexpected {kind}, reason={reason}")
    return event


class Bot:
    def __init__(self, config, listen_only=False):
        self.config = config
        self.listen_only = listen_only
        self.stats = Counter()
        self.channel_stats = {idx: Counter() for idx in config.channels}
        self.user_last = OrderedDict()
        self.seen = OrderedDict()
        self.channel_last = {}
        self.global_last = -math.inf
        self.started = time.monotonic()
        self.radio_name = config.bot_name
        self.user_ttl = max(60, *(c.user_cooldown for c in config.channels.values()))

    def count(self, reason, chan=None):
        self.stats[reason] += 1
        if chan in self.channel_stats:
            self.channel_stats[chan][reason] += 1

    def report(self):
        keys = ("connections", "reconnects", "polls", "health_ok", "received",
                "other_channel", "disabled", "other_message", "malformed", "self",
                "not_trigger", "unknown_hops", "over_hops", "duplicate",
                "user_cooldown", "channel_cooldown", "bot_wide_cooldown",
                "listen_only", "reply_too_long", "sent", "send_uncertain",
                "command_failures", "session_failures", "background_failures")
        log.info("STATS uptime=%ds %s", time.monotonic() - self.started,
                 " ".join(f"{key}={self.stats[key]}" for key in keys))
        for idx, counts in self.channel_stats.items():
            if self.config.channels[idx].enabled:
                log.info("CHANNEL STATS index=%d name=%r %s", idx,
                         self.config.channels[idx].name,
                         " ".join(f"{key}={counts[key]}" for key in keys[4:23]))

    def prune(self, now):
        for cache, ttl in ((self.seen, DEDUP_TTL),
                           (self.user_last, self.user_ttl)):
            while cache:
                oldest = next(iter(cache.values()))
                if now - oldest <= ttl and len(cache) <= CACHE_LIMIT:
                    break
                cache.popitem(last=False)

    def reject(self, reason, chan=None, sender="?", detail=""):
        self.count(reason, chan)
        log.info("IGNORE %s channel=%r sender=%r %s", reason, chan, sender, detail)

    async def handle(self, radio, msg):
        if not isinstance(msg, dict):
            self.count("received")
            self.reject("malformed")
            return
        chan, text = msg.get("channel_idx"), msg.get("text")
        if type(chan) is not int:
            self.count("received")
            self.reject("malformed")
            return
        self.count("received", chan)
        cfg = self.config.channels.get(chan)
        hops = get_hops(msg)
        snr = metric(msg, "SNR", 1, "dB")
        rssi = metric(msg, "RSSI", 0, "dBm")
        if self.listen_only or (cfg and cfg.enabled and cfg.log_messages):
            log.info("RX channel=%d name=%r hops=%s snr=%s rssi=%s text=%r",
                     chan, cfg.name if cfg else "unconfigured", hops, snr, rssi, text)
        if not isinstance(text, str):
            self.reject("malformed", chan)
            return
        if cfg is None:
            self.reject("other_channel", chan)
            return
        if not cfg.enabled:
            self.reject("disabled", chan)
            return
        if self.listen_only or cfg.listen_only:
            self.count("listen_only", chan)
            return
        sender, sep, body = text.partition(":")
        sender = sender.strip()
        if not sep or not sender:
            self.reject("malformed", chan)
            return
        if sender.casefold() in {self.config.bot_name.casefold(), self.radio_name.casefold()}:
            self.reject("self", chan, sender)
            return
        if normalize(body) not in cfg.triggers:
            self.reject("not_trigger", chan, sender)
            return
        if hops is None:
            self.reject("unknown_hops", chan, sender)
            return
        if hops > cfg.max_hops:
            self.reject("over_hops", chan, sender, f"hops={hops} max={cfg.max_hops}")
            return
        now = time.monotonic()
        self.prune(now)
        name_key = (chan, sender.casefold())
        stamp = msg.get("sender_timestamp")
        key = (chan, sender.casefold(), stamp, normalize(body)) if type(stamp) is int and stamp > 0 else None
        if key is not None and key in self.seen:
            self.reject("duplicate", chan, sender)
            return
        for reason, last, cooldown in (
                ("user_cooldown", self.user_last.get(name_key, -math.inf), cfg.user_cooldown),
                ("channel_cooldown", self.channel_last.get(chan, -math.inf), cfg.channel_cooldown),
                ("bot_wide_cooldown", self.global_last, self.config.bot_wide_cooldown)):
            elapsed = now - last
            if elapsed < cooldown:
                self.reject(reason, chan, sender, f"remaining={cooldown-elapsed:.1f}s")
                return
        display = sender.encode("utf-8")[:48].decode("utf-8", "ignore")
        reply = cfg.response_template.format(sender=display, snr=snr, rssi=rssi, hops=hops,
                                             time=datetime.now().strftime("%H:%M:%S"),
                                             channel=cfg.name, bot_name=self.config.bot_name)
        if not reply.strip() or len(reply.encode("utf-8")) > MAX_REPLY_BYTES:
            self.reject("reply_too_long", chan, sender)
            return
        # Reserve before sending; never retry an uncertain transmission.
        self.user_last.pop(name_key, None)
        self.user_last[name_key] = now
        self.channel_last[chan] = self.global_last = now
        if key is not None:
            self.seen[key] = now
        self.prune(now)
        log.info("TX attempt channel=%d name=%r %s", chan, cfg.name, reply)
        try:
            await command("send_chan_msg", radio.commands.send_chan_msg(chan, reply),
                          {EventType.OK}, self.stats)
        except SessionError:
            self.count("send_uncertain", chan)
            log.warning("TX not confirmed by companion; not replaying")
            raise
        self.count("sent", chan)
        log.info("TX accepted by companion channel=%d (not an over-air delivery receipt)", chan)

    async def session(self, radio, stop, background_error):
        radio.set_decrypt_channel_logs(True)
        # Validate all enabled channels before allowing ANY responses.
        # Fetching channel information also loads keys in the parser for
        # packet-specific RSSI correlation. Never log channel keys.
        for idx, cfg in self.config.channels.items():
            if not cfg.enabled:
                continue
            if stop.is_set():
                return
            channel = await command(f"get_channel({idx})", radio.commands.get_channel(idx),
                                    {EventType.CHANNEL_INFO}, self.stats)
            name = channel.payload.get("channel_name")
            if channel.payload.get("channel_idx") != idx or name != cfg.name:
                message = f"Index {idx} is {name!r}, expected {cfg.name!r}"
                if not self.listen_only:
                    raise ConfigError(message + "; refusing to transmit.")
                log.warning("%s; global listen-only mode", message)
            log.info("CHANNEL index=%d actual=%r configured=%r mode=%s max_hops=%d",
                     idx, name, cfg.name,
                     "listen" if self.listen_only or cfg.listen_only else "reply", cfg.max_hops)
            heartbeat()
        self.radio_name = (radio.self_info or {}).get("name") or self.config.bot_name
        self.stats["connections"] += 1
        log.info("CONNECTED radio=%r port=%s", self.radio_name, self.config.serial_port)
        notify("STATUS=Connected; polling MeshCore messages")
        next_health = next_stats = time.monotonic()
        drained = 0
        while not stop.is_set():
            if background_error.is_set():
                raise SessionError("An unhandled asyncio background exception occurred")
            if not radio.is_connected or not os.path.exists(self.config.serial_port):
                raise SessionError("Serial device disconnected or disappeared")
            now = time.monotonic()
            if now >= next_health:
                await command("get_time", radio.commands.get_time(),
                              {EventType.CURRENT_TIME}, self.stats)
                self.stats["health_ok"] += 1
                log.info("HEALTH OK: companion responded to local clock query")
                next_health = time.monotonic() + HEALTH_INTERVAL
                heartbeat()
            if now >= next_stats:
                self.report()
                next_stats = now + STATS_INTERVAL
            # Deliberately DO NOT start_auto_message_fetching or subscribe to
            # CHANNEL_MSG_RECV: manual fetching has a single supervised owner.
            result = await command("get_msg", radio.commands.get_msg(timeout=COMMAND_TIMEOUT),
                                   {EventType.NO_MORE_MSGS, EventType.CHANNEL_MSG_RECV,
                                    EventType.CONTACT_MSG_RECV, EventType.CHANNEL_DATA_RECV},
                                   self.stats)
            self.stats["polls"] += 1
            heartbeat()
            if result.type == EventType.NO_MORE_MSGS:
                drained = 0
                await pause(stop, POLL_INTERVAL)
            else:
                if result.type == EventType.CHANNEL_MSG_RECV:
                    await self.handle(radio, result.payload)
                else:
                    self.stats["other_message"] += 1
                    log.debug("Ignored non-channel-text event %s", result.type)
                drained += 1
                if drained >= MAX_DRAIN:
                    drained = 0
                    await pause(stop, 0.1)


async def disconnect(radio):
    try:
        await asyncio.wait_for(radio.disconnect(), CLEANUP_TIMEOUT)
    except Exception as exc:
        # Avoid opening another serial session if release cannot be confirmed.
        log.critical("Cleanup failed; exiting process for systemd restart: %r", exc)
        raise RuntimeError("Uncertain serial cleanup") from exc


async def main(config, listen_only):
    log.info("Starting %s meshcore=%s port=%s channels=%d bot_wide_cooldown=%gs listen_only=%s",
             config.bot_name, version("meshcore"), config.serial_port,
             sum(c.enabled for c in config.channels.values()), config.bot_wide_cooldown, listen_only)
    stop = asyncio.Event()
    background_error = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    def on_loop_error(loop_, context):
        bot.stats["background_failures"] += 1
        loop_.default_exception_handler(context)
        background_error.set()

    bot = Bot(config, listen_only)
    loop.set_exception_handler(on_loop_error)
    failures = 0
    while not stop.is_set():
        radio = None
        background_error.clear()
        session_start = None
        try:
            notify("STATUS=Opening MeshCore serial connection")
            heartbeat()
            log.info("CONNECT %s", config.serial_port)
            radio = await asyncio.wait_for(
                MeshCore.create_serial(config.serial_port, baudrate=config.baud, debug=config.debug,
                                       default_timeout=COMMAND_TIMEOUT,
                                       auto_reconnect=False),
                CONNECT_TIMEOUT)
            if radio is None:
                raise SessionError("Companion did not complete serial handshake")
            session_start = time.monotonic()
            await bot.session(radio, stop, background_error)
            if not stop.is_set():
                raise SessionError("Message session returned unexpectedly")
        except ConfigError:
            log.exception("Configuration failure; refusing to transmit")
            raise
        except asyncio.TimeoutError:
            # Only the outer factory wait propagates a bare TimeoutError.
            # Transport ownership may be unknown; let systemd restart us.
            log.exception("Serial connection timed out; requesting fresh process")
            raise
        except Exception:
            bot.stats["session_failures"] += 1
            log.exception("SESSION FAILED")
            if session_start is not None and time.monotonic() - session_start >= HEALTH_INTERVAL * 2:
                failures = 0  # Previously stable; reset exponential backoff.
            failures += 1
            if radio is None and not os.path.exists(config.serial_port):
                log.warning("Serial port currently missing")
        finally:
            if radio is not None:
                await disconnect(radio)

        if stop.is_set():
            break
        if failures >= MAX_FAILED_SESSIONS:
            raise RuntimeError("Repeated session failures; requesting fresh process")
        delay = min(RECONNECT_MAX, RECONNECT_MIN * 2 ** (failures - 1))
        bot.stats["reconnects"] += 1
        log.warning("RECOVERY: reopening serial connection in %.1fs (failure %d/%d)",
                    delay, failures, MAX_FAILED_SESSIONS)
        notify("STATUS=Recovering MeshCore serial connection")
        heartbeat()
        await pause(stop, delay)
    bot.report()
    notify("STOPPING=1\nSTATUS=Stopping MeshCore bot")
    log.info("Stopped cleanly")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--listen-only", action="store_true", help="Log received messages; never transmit")
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG, help="Path to JSON configuration")
    parser.add_argument("--check-config", action="store_true", help="Validate JSON without opening the radio")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        config = load_config(args.config)
        if args.check_config:
            print(f"Configuration OK: {args.config}")
            for idx, cfg in config.channels.items():
                mode = "disabled" if not cfg.enabled else "listen" if cfg.listen_only else "reply"
                print(f"  {idx}: {cfg.name} ({mode})")
            raise SystemExit(0)
        from meshcore import MeshCore, EventType
        if version("meshcore") != "2.3.24":
            log.warning("Expected meshcore 2.3.24; installed %s", version("meshcore"))
        if config.debug:
            logging.getLogger().setLevel(logging.DEBUG)
        logging.getLogger("meshcore").setLevel(logging.DEBUG if config.debug else logging.WARNING)
        asyncio.run(main(config, args.listen_only))
    except ConfigError as exc:
        log.error("Configuration error: %s", exc)
        raise SystemExit(78)
    except Exception:
        log.exception("Fatal bot error")
        raise SystemExit(1)
