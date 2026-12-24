# pypurs: raw
import asyncio
import base64
import sys


def _get_ee_cls():
    cls = sys.modules.get("_pypurs_event_emitter_cls")
    if cls is not None:
        return cls

    class _FallbackEE:
        def __init__(self):
            self._listeners: dict = {}
            self._max_listeners = 10

        def on(self, event_name, cb):
            self._listeners.setdefault(event_name, []).append((cb, False))
            return self

        def once(self, event_name, cb):
            self._listeners.setdefault(event_name, []).append((cb, True))
            return self

        def off(self, event_name, cb):
            lst = self._listeners.get(event_name)
            if lst:
                for i in range(len(lst) - 1, -1, -1):
                    if lst[i][0] is cb or lst[i][0] == cb:
                        del lst[i]
                        break
            return self

        def emit(self, event_name, *args):
            lst = self._listeners.get(event_name)
            if not lst:
                return False
            snapshot = list(lst)
            remaining = [e for e in lst if not e[1]]
            if remaining:
                self._listeners[event_name] = remaining
            else:
                self._listeners.pop(event_name, None)
            for cb, _ in snapshot:
                cb(*args)
            return True

    return _FallbackEE


def _encode_str(s: str, enc: str) -> bytes:
    e = (enc or "utf8").lower().replace("-", "")
    if e in ("utf8", "utf_8"):
        return s.encode("utf-8")
    if e == "ascii":
        return bytes(ord(c) & 0x7F for c in s)
    if e in ("latin1", "binary"):
        return bytes(ord(c) & 0xFF for c in s)
    if e in ("utf16le", "ucs2"):
        return s.encode("utf-16-le", "surrogatepass")
    if e == "hex":
        clean = s[: len(s) - (len(s) % 2)]
        return bytes.fromhex(clean)
    if e == "base64":
        pad = "=" * ((4 - (len(s) % 4)) % 4)
        return base64.b64decode(s + pad)
    if e == "base64url":
        pad = "=" * ((4 - (len(s) % 4)) % 4)
        return base64.urlsafe_b64decode(s + pad)
    return s.encode("utf-8")


def _decode_bytes(b: bytes | bytearray | memoryview, enc: str) -> str:
    raw = bytes(b)
    e = (enc or "utf8").lower().replace("-", "")
    if e in ("utf8", "utf_8"):
        return raw.decode("utf-8", "replace")
    if e == "ascii":
        return "".join(chr(x & 0x7F) for x in raw)
    if e in ("latin1", "binary"):
        return raw.decode("latin1")
    if e in ("utf16le", "ucs2"):
        trimmed = raw[: len(raw) - (len(raw) % 2)]
        return trimmed.decode("utf-16-le", "replace")
    if e == "hex":
        return raw.hex()
    if e == "base64":
        return base64.b64encode(raw).decode("ascii")
    if e == "base64url":
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    return raw.decode("utf-8", "replace")


class _PyStream(_get_ee_cls()):
    def __init__(self, on_write=None, on_end=None, allow_half_open=True):
        super().__init__()
        self._buf = bytearray()
        self._encoding = None
        self._default_encoding = "utf8"
        self._flowing = None
        self.readable = True
        self.readableEnded = False
        self.readableHighWaterMark = 16384
        self.writeable = True
        self.writable = True
        self.writeableEnded = False
        self.writableEnded = False
        self.writeableFinished = False
        self.writableFinished = False
        self.writeableHighWaterMark = 16384
        self.writeableNeedDrain = False
        self._corked = 0
        self._cork_queue: list = []
        self.errored = None
        self.closed = False
        self.destroyed = False
        self.allowHalfOpen = allow_half_open
        self._pipes: list = []
        self._end_emitted = False
        self._on_write = on_write
        self._on_end = on_end

    @property
    def readableFlowing(self):
        return self._flowing

    @property
    def readableLength(self):
        return len(self._buf)

    @property
    def writeableCorked(self):
        return self._corked

    @property
    def writeableLength(self):
        return sum(len(c) for c in self._cork_queue)

    def _format_chunk(self, raw: bytes):
        if self._encoding is not None:
            return _decode_bytes(raw, self._encoding)
        return memoryview(bytearray(raw))

    def push_bytes(self, data: bytes | bytearray | memoryview | None):
        if data is None:
            self.readableEnded = True
            if self._flowing is True and not self._buf and not self._end_emitted:
                self._end_emitted = True
                self.emit("end")
            elif self._flowing is not True:
                self.emit("readable")
            return
        raw = bytes(data)
        if not raw:
            return
        if self._flowing is True:
            self.emit("data", self._format_chunk(raw))
        else:
            self._buf.extend(raw)
            self.emit("readable")

    def _schedule_flush(self):
        if getattr(self, "_flush_scheduled", False):
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            self._flush_readable()
            return
        self._flush_scheduled = True
        pending = sys.modules.setdefault("_pypurs_pending_tasks", set())

        async def _do_flush():
            await asyncio.sleep(0)
            self._flush_scheduled = False
            if self._flowing is True:
                self._flush_readable()

        t = loop.create_task(_do_flush())
        pending.add(t)
        t.add_done_callback(pending.discard)

    def _flush_readable(self):
        if self._buf:
            raw = bytes(self._buf)
            self._buf.clear()
            self.emit("data", self._format_chunk(raw))
        if self.readableEnded and not self._end_emitted:
            self._end_emitted = True
            self.emit("end")

    def on(self, event_name, cb):
        super().on(event_name, cb)
        if event_name == "data":
            self._flowing = True
            if self._buf or (self.readableEnded and not self._end_emitted):
                self._schedule_flush()
        elif event_name == "readable" and (self._buf or self.readableEnded):
            self.emit("readable")
        elif event_name == "end" and self.readableEnded and not self._buf and not self._end_emitted:
            self._flowing = True
            self._schedule_flush()
        return self

    def once(self, event_name, cb):
        super().once(event_name, cb)
        if event_name == "data":
            self._flowing = True
            if self._buf or (self.readableEnded and not self._end_emitted):
                self._schedule_flush()
        elif event_name == "readable" and (self._buf or self.readableEnded):
            self.emit("readable")
        elif event_name == "end" and self.readableEnded and not self._buf and not self._end_emitted:
            self._flowing = True
            self._schedule_flush()
        return self

    def setEncoding(self, enc):
        self._encoding = enc
        return self

    def setDefaultEncoding(self, enc):
        self._default_encoding = enc
        return self

    def resume(self):
        self._flowing = True
        self.emit("resume")
        self._flush_readable()
        return self

    def pause(self):
        self._flowing = False
        self.emit("pause")
        return self

    def isPaused(self):
        return self._flowing is False

    def read(self, size=None):
        if not self._buf:
            if self.readableEnded and not self._end_emitted:
                self._end_emitted = True
                self.emit("end")
            return None
        if size is None or size >= len(self._buf):
            raw = bytes(self._buf)
            self._buf.clear()
        else:
            n = max(0, int(size))
            raw = bytes(self._buf[:n])
            del self._buf[:n]
        return self._format_chunk(raw)

    def _deliver_write(self, raw: bytes):
        if self._on_write is not None:
            self._on_write(self, raw)
        else:
            self.push_bytes(raw)

    def write(self, data, enc_or_cb=None, cb=None):
        enc = None
        callback = None
        if callable(enc_or_cb):
            callback = enc_or_cb
        else:
            enc = enc_or_cb
            callback = cb
        if self.destroyed or self.writeableEnded:
            err = self.errored or RuntimeError("write after end")
            self.errored = err
            if self.listenerCount("error") > 0:
                self.emit("error", err)
            if callback is not None:
                callback(err)
            return False
        if isinstance(data, str):
            raw = _encode_str(data, enc or self._default_encoding)
        else:
            raw = bytes(data)
        if self._corked > 0:
            self._cork_queue.append(raw)
        else:
            self._deliver_write(raw)
        if callback is not None:
            callback(None)
        return True

    def cork(self):
        self._corked += 1

    def uncork(self):
        if self._corked > 0:
            self._corked -= 1
            if self._corked == 0 and self._cork_queue:
                combined = b"".join(self._cork_queue)
                self._cork_queue.clear()
                self._deliver_write(combined)

    def end(self, cb=None):
        if self.destroyed or self.errored is not None:
            err = self.errored or RuntimeError("stream destroyed")
            if cb is not None:
                cb(err)
            return self
        if self._cork_queue:
            combined = b"".join(self._cork_queue)
            self._cork_queue.clear()
            self._corked = 0
            self._deliver_write(combined)
        self.writeableEnded = True
        self.writableEnded = True
        self.writeable = False
        self.writable = False
        if self._on_end is not None:
            self._on_end(self)
        else:
            self.push_bytes(None)
        self.writeableFinished = True
        self.writableFinished = True
        self.emit("finish")
        if cb is not None:
            cb(None)
        return self

    def destroy(self, err=None):
        self.destroyed = True
        self.readable = False
        self.writeable = False
        self.writable = False
        if err is not None:
            self.errored = err
            if self.listenerCount("error") > 0:
                self.emit("error", err)
        if not self.closed:
            self.closed = True
            self.emit("close")
        return self

    def pipe(self, dst, cb=None):
        def _on_data(chunk):
            dst.write(chunk)

        def _on_end():
            dst.end()

        self._pipes.append((dst, _on_data, _on_end))
        dst.emit("pipe", self)
        self.on("data", _on_data)
        self.on("end", _on_end)
        if cb is not None:
            dst.once("finish", lambda: cb(None))
        return dst

    def unpipe(self, dst=None):
        kept = []
        for entry in self._pipes:
            d, on_d, on_e = entry
            if dst is None or d is dst:
                self.off("data", on_d)
                self.off("end", on_e)
                d.emit("unpipe", self)
            else:
                kept.append(entry)
        self._pipes = kept
        return self


sys.modules["_pypurs_stream_cls"] = _PyStream


def setEncodingImpl(s, enc):
    return s.setEncoding(enc)


def readChunkImpl(useBuffer, useString, chunk):
    if isinstance(chunk, (bytes, bytearray, memoryview)):
        return useBuffer(memoryview(bytearray(chunk)) if isinstance(chunk, bytes) else chunk)
    if isinstance(chunk, str):
        return useString(chunk)
    raise TypeError(f"Node.Stream.readChunkImpl: expected String or Buffer, got: {type(chunk)}")


def readableImpl(r):
    return bool(r.readable)


def readableEndedImpl(r):
    return bool(r.readableEnded)


def readableFlowingImpl(r):
    return r.readableFlowing


def readableHighWaterMarkImpl(r):
    return int(r.readableHighWaterMark)


def readableLengthImpl(r):
    return int(r.readableLength)


def resumeImpl(r):
    return r.resume()


def pauseImpl(r):
    return r.pause()


def isPausedImpl(r):
    return bool(r.isPaused())


def pipeImpl(r, w):
    return r.pipe(w)


def pipeCbImpl(r, w, cb):
    return r.pipe(w, cb)


def unpipeAllImpl(r):
    return r.unpipe()


def unpipeImpl(r, w):
    return r.unpipe(w)


def readImpl(r):
    return r.read()


def readSizeImpl(r, size):
    return r.read(size)


def writeImpl(w, buf):
    return bool(w.write(buf))


def writeCbImpl(w, buf, cb):
    return bool(w.write(buf, cb))


def writeStringImpl(w, s, enc):
    return bool(w.write(s, enc))


def writeStringCbImpl(w, s, enc, cb):
    return bool(w.write(s, enc, cb))


def corkImpl(w):
    w.cork()


def uncorkImpl(w):
    w.uncork()


def setDefaultEncodingImpl(w, enc):
    w.setDefaultEncoding(enc)


def endCbImpl(w, cb):
    w.end(cb)


def endImpl(w):
    w.end()


def writeableImpl(w):
    return bool(w.writeable)


def writeableEndedImpl(w):
    return bool(w.writeableEnded)


def writeableCorkedImpl(w):
    return int(w.writeableCorked)


def erroredImpl(w):
    return w.errored


def writeableFinishedImpl(w):
    return bool(w.writeableFinished)


def writeableHighWaterMarkImpl(w):
    return int(w.writeableHighWaterMark)


def writeableLengthImpl(w):
    return int(w.writeableLength)


def writeableNeedDrainImpl(w):
    return bool(w.writeableNeedDrain)


def destroyImpl(w):
    return w.destroy()


def destroyErrorImpl(w, e):
    return w.destroy(e)


def closedImpl(w):
    return bool(w.closed)


def destroyedImpl(w):
    return bool(w.destroyed)


def allowHalfOpenImpl(d):
    return bool(d.allowHalfOpen)


def pipelineImpl(src, transforms, dst, cb):
    cur = src
    try:
        for tr in transforms:
            cur = cur.pipe(tr)
        cur.pipe(dst)
        if dst.writeableFinished:
            cb(None)
        else:
            dst.once("finish", lambda: cb(None))
            dst.once("error", lambda e: cb(e))
    except Exception as exc:
        cb(exc)


def readableFromStrImpl(s, encoding):
    st = _PyStream()
    st.push_bytes(_encode_str(s, encoding))
    st.push_bytes(None)
    return st


def readableFromBufImpl(buf):
    st = _PyStream()
    st.push_bytes(buf)
    st.push_bytes(None)
    return st


def newPassThrough():
    return _PyStream()
