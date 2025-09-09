#!/usr/bin/env python3
"""
RBD9103 Picoammeter Low-Speed Protocol Simulator (TCP)

Implements a subset of the documented protocol for low-speed communication.

NOTES / ASSUMPTIONS:
- High-speed only commands (f, i, s, U, lowercase variants) are rejected with an &E error message.
- Calibration commands are stubbed; only reporting / toggling autocal state is functional.
- The logging chart interval (L) is stored but not actively used.
- The external offset null (N) is simulated (sets a small offset).
- Auto-ranging is simplistic and based on simulated measurement magnitude.
- Digits setting (V) affects the number of digits after the decimal point (5–8). The total field
  is still padded to fit the low-speed format.
- The protocol examples show a sample format:
    &S,#%%%%%,$*.*******,@@\r\n
  We implement:
    &S,#RANGE,$X.XXXXXXX,UU\r\n
  Where:
    #  = = (stable), < (under), > (over), * (unstable)
    RANGE = fixed-width 5-char code (e.g. 2nA  , 20nA , 200nA, 2uA , 20uA , 200uA, 2mA )
    $ = sign (+/-)
    X.XXXXXXX = sign handled separately; integer digit + '.' + up to 7 fractional digits (truncated / padded)
    UU = units (nA, uA, or mA)
- Immediate sample request (&S) produces one sample.
- Auto sampling (&Ixxxx) starts a background task sending samples at interval (ms) until &I0000.
- Bias (&B1 / &B0) auto-disables if input is grounded (&G1).

USAGE:
    python rbd9103_sim.py --host 127.0.0.1 --port 9103 [--persist config.json]

Connect via (e.g.) `nc 127.0.0.1 9103` and send commands like:
    &Q
    &R3
    &S
    &I0500        (start autosampling every 500 ms)
    &I0000        (stop autosampling)
    &G1
    &G0
    &B1
    &V7
    &Z

All commands must begin with '&'. Whitespace after newline is ignored.
"""

import argparse
import asyncio
import json
import os
import random
import signal
import sys
import time
import logging
from dataclasses import dataclass, asdict, field
from typing import Optional, Dict, Tuple

PRODUCT_KEY = "9103-000"  # Normal-speed variant

RANGE_TABLE = {
    0: ("AUTO ", 2e-9),   # internal FS used only for auto heuristics (start at smallest)
    1: ("2nA  ", 2e-9),
    2: ("20nA ", 20e-9),
    3: ("200nA", 200e-9),
    4: ("2uA  ", 2e-6),
    5: ("20uA ", 20e-6),
    6: ("200uA", 200e-6),
    7: ("2mA  ", 2e-3),
}

UNITS_BY_RANGE = {
    1: "nA", 2: "nA", 3: "nA",
    4: "uA", 5: "uA", 6: "uA",
    7: "mA"
}

# For formatting, we scale the measurement to the unit chosen.
SCALE_FACTORS = {
    "nA": 1e9,
    "uA": 1e6,
    "mA": 1e3,
}

LOW_SPEED_ONLY_UNSUPPORTED = {'f', 'i', 's', 'U'}  # will produce &E

@dataclass
class DeviceConfig:
    bias_enabled: bool = False
    input_grounded: bool = False
    auto_range: bool = True
    range_code: int = 1  # current numeric range (if not auto)
    digits: int = 5  # 5..8
    sample_interval_ms: int = 0  # 0 = off
    log_interval_ms: int = 1000
    device_id: str = "SIM9103  "  # up to 10 chars
    filter_setting: int = 0  # allowed: 0,2,4,8,16,32,64
    autocal_enabled: bool = True
    ext_offset_correction: float = 0.0
    chart_gain_adj: float = 1.0  # placeholder
    chart_zero_adj: float = 0.0  # placeholder
    stored: bool = False

    def clamp(self):
        self.digits = max(5, min(8, self.digits))
        self.device_id = (self.device_id[:10]).ljust(10)

@dataclass
class RuntimeState:
    offset_cal_in_progress: bool = False
    last_offset_cal_time: float = 0.0
    current_meas_value: float = 0.0  # raw amps
    unstable: bool = False

class RBD9103Simulator:
    def __init__(self, persist_path: Optional[str] = None, logger: Optional[logging.Logger] = None):
        self.cfg = DeviceConfig()
        self.state = RuntimeState()
        self.persist_path = persist_path
        self._autosample_task: Optional[asyncio.Task] = None
        self._clients = set()
        self.logger = logger or logging.getLogger("rbd9103_sim")
        if persist_path and os.path.isfile(persist_path):
            try:
                with open(persist_path, "r") as f:
                    data = json.load(f)
                for k, v in data.items():
                    if hasattr(self.cfg, k):
                        setattr(self.cfg, k, v)
                self.cfg.clamp()
                self.logger.info(f"Loaded persisted configuration from {persist_path}")
            except Exception as e:
                self.logger.warning(f"Could not load persisted config: {e}")

    # -----------------------------------------------------------------------------
    # Networking
    # -----------------------------------------------------------------------------
    async def start(self, host: str, port: int):
        server = await asyncio.start_server(self.handle_client, host, port)
        addrs = ", ".join(str(sock.getsockname()) for sock in server.sockets)
        self.logger.info(f"RBD9103 Simulator listening on {addrs}")
        async with server:
            await server.serve_forever()

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        addr = writer.get_extra_info('peername')
        self.logger.info(f"Client connected: {addr}")
        self._clients.add(writer)
        buffer = b""
        try:
            while not reader.at_eof():
                data = await reader.read(1024)
                if not data:
                    break
                buffer += data
                # Parse for '&' commands; allow newline or next '&' to delimit
                while True:
                    idx = buffer.find(b'&')
                    if idx == -1:
                        # discard any prior garbage before next '&'
                        buffer = b""
                        break
                    if idx > 0:
                        # drop leading garbage
                        buffer = buffer[idx:]
                    # Look ahead for next '&'
                    next_idx = buffer.find(b'&', 1)
                    if next_idx == -1:
                        # Need more data unless ended with newline
                        if b'\n' in buffer or b'\r' in buffer:
                            # treat newline as terminator
                            segment = buffer
                            buffer = b""
                            await self.process_raw(segment.decode(errors='ignore').strip(), writer)
                        break
                    else:
                        segment = buffer[:next_idx]
                        buffer = buffer[next_idx:]
                        await self.process_raw(segment.decode(errors='ignore').strip(), writer)
        except Exception as e:
            self.logger.error(f"Client handler error: {e}")
        finally:
            self.logger.info(f"Client disconnected: {addr}")
            self._clients.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except:
                pass

    # -----------------------------------------------------------------------------
    # Command Processing
    # -----------------------------------------------------------------------------
    async def process_raw(self, msg: str, writer: asyncio.StreamWriter):
        # Ensure starts with &
        if not msg.startswith('&'):
            return
        cmd_body = msg[1:]
        if not cmd_body:
            return
        cmd_id = cmd_body[0]
        params = cmd_body[1:]

        if cmd_id in LOW_SPEED_ONLY_UNSUPPORTED:
            await self.send_error(writer, f"Command '{cmd_id}' requires high-speed mode (unsupported here)")
            return

        handler_map = {
            'A': self.cmd_ack,
            'B': self.cmd_bias,
            'C': self.cmd_cal,
            'D': self.cmd_reset,
            'F': self.cmd_filter,
            'G': self.cmd_ground,
            'I': self.cmd_interval,
            'K': self.cmd_key,
            'L': self.cmd_log_interval,
            'M': self.cmd_menu,
            'N': self.cmd_ext_offset_null,
            'P': self.cmd_device_id,
            'Q': self.cmd_query,
            'R': self.cmd_range,
            'S': self.cmd_sample,
            'V': self.cmd_digits,
            'Z': self.cmd_store,
        }
        func = handler_map.get(cmd_id)
        if func:
            try:
                result = await func(params, writer)
                if result == "ACK":
                    await self.send_ack(writer)
            except Exception as e:
                await self.send_error(writer, f"Exception: {e}")
        else:
            await self.send_error(writer, f"Unknown command '{cmd_id}'")

    # -----------------------------------------------------------------------------
    # Individual Command Implementations
    # -----------------------------------------------------------------------------
    async def cmd_ack(self, params: str, writer):
        # PC can send &A just to keep LED (here ignored)
        # We do nothing (no echo)
        pass

    async def cmd_bias(self, params: str, writer):
        if params not in ("0", "1"):
            return await self.send_error(writer, "Bias param must be 0 or 1")
        if self.cfg.input_grounded and params == "1":
            # bias auto-off when grounded
            self.cfg.bias_enabled = False
            await self.send_ack(writer)
            return
        self.cfg.bias_enabled = (params == "1")
        return "ACK"

    async def cmd_cal(self, params: str, writer):
        if not params:
            return await self.send_error(writer, "Missing calibration subcommand")
        sub = params[0].upper()
        if sub == '1':
            # start offset calibration (simulate delay)
            asyncio.create_task(self._simulate_offset_cal(writer))
            return "ACK"
        elif sub == '5':
            self.cfg.chart_gain_adj = 1.0
            self.cfg.chart_zero_adj = 0.0
            return "ACK"
        elif sub == '6':
            self.cfg.chart_zero_adj += 0.01
            return "ACK"
        elif sub == '7':
            self.cfg.chart_zero_adj -= 0.01
            return "ACK"
        elif sub == '8':
            self.cfg.chart_gain_adj *= 1.01
            return "ACK"
        elif sub == '9':
            self.cfg.chart_gain_adj /= 1.01
            return "ACK"
        elif sub == 'A':
            if len(params) >= 2 and params[1] in ('1', '2'):
                self.cfg.autocal_enabled = (params[1] == '1')
                return "ACK"
            return await self.send_error(writer, "Use CA1 or CA2 to enable/disable autocal")
        elif sub == 'F':
            # apply factory offset (stub)
            self.state.current_meas_value += 0.0
            return "ACK"
        elif sub == 'R':
            # runtime calibration values
            txt = f"&A CAL-RUNTIME,ZERO={self.cfg.chart_zero_adj:.4f},GAIN={self.cfg.chart_gain_adj:.5f}\r\n"
            writer.write(txt.encode())
            await writer.drain()
        elif sub == 'Q':
            # stored calibration constants (simulate)
            txt = "&A CAL-STORED,DEFAULTS=1\r\n"
            writer.write(txt.encode())
            await writer.drain()
        else:
            await self.send_error(writer, f"Unknown calibration code '{sub}'")

    async def _simulate_offset_cal(self, writer):
        if self.state.offset_cal_in_progress:
            return
        self.state.offset_cal_in_progress = True
        await asyncio.sleep(1.0)
        self.state.offset_cal_in_progress = False
        self.state.last_offset_cal_time = time.time()
        # Acknowledge completion (device might send &A)
        await self.send_ack(writer)

    async def cmd_reset(self, params: str, writer):
        self.cfg = DeviceConfig()
        self.state = RuntimeState()
        return "ACK"

    async def cmd_filter(self, params: str, writer):
        if not params.isdigit():
            return await self.send_error(writer, "Filter param must be numeric (000,002,...,064)")
        val = int(params)
        if val not in (0,2,4,8,16,32,64):
            return await self.send_error(writer, "Invalid filter value")
        self.cfg.filter_setting = val
        return "ACK"

    async def cmd_ground(self, params: str, writer):
        if params not in ('0', '1'):
            return await self.send_error(writer, "Ground param must be 0 or 1")
        self.cfg.input_grounded = (params == '1')
        if self.cfg.input_grounded:
            self.cfg.bias_enabled = False  # auto off
        return "ACK"

    async def cmd_interval(self, params: str, writer):
        if len(params) != 4:
            return await self.send_error(writer, "Interval must be 4 digits (0000-9999)")
        if not params.isdigit():
            return await self.send_error(writer, "Interval must be digits")
        val = int(params)
        if val != 0 and not (20 <= val <= 9999):
            return await self.send_error(writer, "Interval range 0020-9999 or 0000 to stop")
        self.cfg.sample_interval_ms = val
        await self._restart_autosample_task()
        return "ACK"

    async def cmd_key(self, params: str, writer):
        txt = f"&A {PRODUCT_KEY}\r\n"
        writer.write(txt.encode())
        await writer.drain()

    async def cmd_log_interval(self, params: str, writer):
        if len(params) != 4 or not params.isdigit():
            return await self.send_error(writer, "Logging interval must be 4 digits")
        val = int(params)
        if not (50 <= val <= 9999):
            return await self.send_error(writer, "Logging interval 0050-9999")
        self.cfg.log_interval_ms = val
        return "ACK"

    async def cmd_menu(self, params: str, writer):
        # Provide a minimal menu
        menu = (
            "&A COMMAND MENU (SIMULATED)\r\n"
            "&A Bx Bias 0/1\r\n"
            "&A Cx Calibration ops\r\n"
            "&A D  Reset\r\n"
            "&A Fnnn Filter\r\n"
            "&A Gx Ground 0/1\r\n"
            "&A Innnn Interval ms\r\n"
            "&A K  Product Key\r\n"
            "&A Lnnnn Log interval\r\n"
            "&A N  External Offset Null\r\n"
            "&A P<id> Set Device ID\r\n"
            "&A Q / Q1 / Q2 Status\r\n"
            "&A Rn Range 0=Auto..7\r\n"
            "&A S  Sample\r\n"
            "&A Vn Digits 5-8\r\n"
            "&A Z  Store Config\r\n"
        )
        writer.write(menu.encode())
        await writer.drain()

    async def cmd_ext_offset_null(self, params: str, writer):
        # Simulate external offset null (not allowed if auto range)
        if self.cfg.auto_range:
            return await self.send_error(writer, "External offset null not allowed in auto range")
        # Introduce a small random offset
        self.cfg.ext_offset_correction = random.uniform(-1e-12, 1e-12)
        return "ACK"

    async def cmd_device_id(self, params: str, writer):
        if not params:
            return await self.send_error(writer, "Missing device ID string")
        self.cfg.device_id = params[:10].ljust(10)
        return "ACK"

    async def cmd_query(self, params: str, writer):
        # Basic status
        rlabel, _ = RANGE_TABLE[self.cfg.range_code if not self.cfg.auto_range else 0]
        range_mode = "AUTO" if self.cfg.auto_range else f"{self.cfg.range_code}"
        bias = 1 if self.cfg.bias_enabled else 0
        gnd = 1 if self.cfg.input_grounded else 0
        filt = self.cfg.filter_setting
        interval = self.cfg.sample_interval_ms
        digits = self.cfg.digits
        id_str = self.cfg.device_id
        autocal = 1 if self.cfg.autocal_enabled else 0
        if params == "1":
            txt = (f"&A Q1,ID={id_str.strip()},RANGE={range_mode},RLABEL={rlabel.strip()},"
                   f"BIAS={bias},GND={gnd},FILT={filt},INT={interval},DIG={digits},"
                   f"AUTOCAL={autocal}\r\n")
        elif params == "2":
            txt = (f"&A Q2,OFFSETCAL_INPROG={int(self.state.offset_cal_in_progress)},"
                   f"LAST_OFFSET_CAL={int(self.state.last_offset_cal_time)},"
                   f"EXT_OFFSET={self.cfg.ext_offset_correction:.3e},"
                   f"CHART_ZERO={self.cfg.chart_zero_adj:.3f},CHART_GAIN={self.cfg.chart_gain_adj:.5f}\r\n")
        else:
            txt = (f"&A Q,RANGE={range_mode},BIAS={bias},GND={gnd},INT={interval},DIG={digits}\r\n")
        writer.write(txt.encode())
        await writer.drain()

    async def cmd_range(self, params: str, writer):
        if not params or not params.isdigit():
            return await self.send_error(writer, "Range param must be digit 0-7")
        code = int(params)
        if code < 0 or code > 7:
            return await self.send_error(writer, "Range must be 0-7")
        if code == 0:
            self.cfg.auto_range = True
        else:
            self.cfg.auto_range = False
            self.cfg.range_code = code
        return "ACK"

    async def cmd_sample(self, params: str, writer):
        # Immediate single sample
        sample_msg = self.build_sample_message()
        writer.write(sample_msg.encode())
        await writer.drain()

    async def cmd_digits(self, params: str, writer):
        if not params or not params.isdigit():
            return await self.send_error(writer, "Digits param must be 5-8")
        d = int(params)
        if d < 5 or d > 8:
            return await self.send_error(writer, "Digits range 5-8")
        self.cfg.digits = d
        return "ACK"

    async def cmd_store(self, params: str, writer):
        # Persist config to file
        if not self.persist_path:
            return await self.send_error(writer, "No persistence enabled for this simulator instance")
        self.cfg.stored = True
        try:
            with open(self.persist_path, "w") as f:
                json.dump(asdict(self.cfg), f, indent=2)
            return "ACK"
        except Exception as e:
            return await self.send_error(writer, f"Persist failed: {e}")

    # -----------------------------------------------------------------------------
    # Sampling / Generation
    # -----------------------------------------------------------------------------
    def build_sample_message(self) -> str:
        # Determine active range
        if self.cfg.auto_range:
            # heuristically pick a range near current measurement
            amp = self.state.current_meas_value
            abs_amp = abs(amp)
            # Choose smallest range whose FS > abs_amp * some margin
            chosen = 7
            for code in range(1, 8):
                _, fs = RANGE_TABLE[code]
                if abs_amp <= fs * 0.9:
                    chosen = code
                    break
            self.cfg.range_code = chosen
        code = self.cfg.range_code
        rlabel, fs = RANGE_TABLE[code]
        # Simulate a measurement around 10% of full-scale
        base = random.uniform(-0.1, 0.1) * fs
        # apply offset corrections & chart adjustments
        value = (base + self.cfg.ext_offset_correction + self.cfg.chart_zero_adj * 1e-12) * self.cfg.chart_gain_adj
        self.state.current_meas_value = value
        # Determine stability / range flags
        abs_val = abs(value)
        if abs_val > fs * 1.05:
            status = '>'
        elif abs_val < fs * 1e-6:
            status = '<'
        else:
            # small chance unstable
            status = '*' if random.random() < 0.02 else '='

        units = UNITS_BY_RANGE.get(code, "nA")
        scale = SCALE_FACTORS[units]
        scaled = value * scale  # value in displayed units

        # digits defines total digits after decimal (we approximate)
        # Format: sign separately, then X.XXXXXXX (one leading digit)
        sign = '+' if scaled >= 0 else '-'
        scaled_abs = abs(scaled)
        # We want 1 integer digit + '.' + up to 7 fractional digits (low-speed)
        # We'll format with up to 'digits' significant fractional digits (bounded by 7)
        frac_digits = min(self.cfg.digits, 7)
        # Ensure at least 1 integer digit; scale if needed (rare with tiny numbers)
        # Format with adequate fractional digits
        fmt = f"{{:0.{frac_digits}f}}"
        num_str = fmt.format(scaled_abs)

        # Ensure there's one digit before decimal; if more, we may truncate to keep width
        # We'll then pad/truncate to 1 + 1 + 7 = 9 chars (including decimal)
        # Example target: X.XXXXXXX (length 9)
        if '.' not in num_str:
            num_str += '.'
        parts = num_str.split('.')
        int_part = parts[0]
        frac_part = parts[1] if len(parts) > 1 else ''
        if len(int_part) == 0:
            int_part = '0'
        # If int_part longer than 1, keep first digit and treat rest as fractional (crude)
        if len(int_part) > 1:
            merged = int_part + frac_part
            int_part = merged[0]
            frac_part = merged[1:]
        # Pad / trim fractional to 7 digits
        frac_part = (frac_part + '0' * 7)[:7]
        core_val = f"{int_part}.{frac_part}"  # length 9
        msg = f"&S,{status}{rlabel},{sign}{core_val},{units}\r\n"
        return msg

    async def _restart_autosample_task(self):
        if self._autosample_task:
            self._autosample_task.cancel()
            try:
                await self._autosample_task
            except:
                pass
            self._autosample_task = None
        if self.cfg.sample_interval_ms > 0:
            self._autosample_task = asyncio.create_task(self._auto_sample_loop())

    async def _auto_sample_loop(self):
        try:
            while self.cfg.sample_interval_ms > 0:
                msg = self.build_sample_message()
                await self.broadcast(msg)
                await asyncio.sleep(self.cfg.sample_interval_ms / 1000.0)
        except asyncio.CancelledError:
            pass

    # -----------------------------------------------------------------------------
    # Utilities
    # -----------------------------------------------------------------------------
    async def broadcast(self, msg: str):
        dead = []
        data = msg.encode()
        for w in self._clients:
            try:
                w.write(data)
                await w.drain()
            except:
                dead.append(w)
        for d in dead:
            self._clients.discard(d)

    async def send_ack(self, writer):
        writer.write(b"&A\r\n")
        await writer.drain()

    async def send_error(self, writer, text: str):
        writer.write(f"&E,{text}\r\n".encode())
        await writer.drain()

# -----------------------------------------------------------------------------
# Main Entrypoint
# -----------------------------------------------------------------------------
def parse_args():
    p = argparse.ArgumentParser(description="RBD9103 Picoammeter Low-Speed Protocol Simulator")
    p.add_argument("--host", default="127.0.0.1", help="Listen host")
    p.add_argument("--port", type=int, default=9103, help="Listen port")
    p.add_argument("--persist", help="Path to JSON file for &Z storage")
    return p.parse_args()

async def main():
    args = parse_args()
    logger = setup_logging()
    sim = RBD9103Simulator(persist_path=args.persist, logger=logger)

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    def _signal_handler():
        stop_event.set()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _signal_handler)
        except NotImplementedError:
            # Windows may not support
            pass

    server_task = asyncio.create_task(sim.start(args.host, args.port))
    await stop_event.wait()
    logger.info("Shutting down...")
    server_task.cancel()
    try:
        await server_task
    except:
        pass

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

# -----------------------------------------------------------------------------
# Logging Setup (placed at end to avoid side-effects on import)
# -----------------------------------------------------------------------------

class ColorFormatter(logging.Formatter):
    """ANSI color formatter for warnings and errors."""
    COLOR_MAP = {
        logging.DEBUG: "\033[36m",      # Cyan
        logging.INFO: "\033[32m",       # Green
        logging.WARNING: "\033[33;1m",  # Bright Yellow
        logging.ERROR: "\033[31;1m",    # Bright Red
        logging.CRITICAL: "\033[41;97m"  # White on Red bg
    }
    RESET = "\033[0m"

    def __init__(self, fmt: str, use_color: bool = True):
        super().__init__(fmt)
        self.use_color = use_color

    def format(self, record: logging.LogRecord) -> str:
        base = super().format(record)
        if self.use_color and record.levelno in self.COLOR_MAP:
            return f"{self.COLOR_MAP[record.levelno]}{base}{self.RESET}"
        return base

def setup_logging() -> logging.Logger:
    logger = logging.getLogger("rbd9103_sim")
    if logger.handlers:
        return logger  # already configured
    handler = logging.StreamHandler()
    use_color = sys.stderr.isatty()
    fmt = "%(asctime)s | %(levelname)-8s | %(message)s"
    handler.setFormatter(ColorFormatter(fmt, use_color=use_color))
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    return logger