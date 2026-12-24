# pypurs: raw
import sys
import zlib


def _stream_cls():
    return sys.modules["_pypurs_stream_cls"]


def createGzip():
    comp = zlib.compressobj(zlib.Z_DEFAULT_COMPRESSION, zlib.DEFLATED, 16 + zlib.MAX_WBITS)

    def _on_write(st, raw):
        out = comp.compress(raw)
        if out:
            st.push_bytes(out)

    def _on_end(st):
        out = comp.flush()
        if out:
            st.push_bytes(out)
        st.push_bytes(None)

    return _stream_cls()(on_write=_on_write, on_end=_on_end)


def createGunzip():
    decomp = zlib.decompressobj(16 + zlib.MAX_WBITS)

    def _on_write(st, raw):
        out = decomp.decompress(raw)
        if out:
            st.push_bytes(out)

    def _on_end(st):
        out = decomp.flush()
        if out:
            st.push_bytes(out)
        st.push_bytes(None)

    return _stream_cls()(on_write=_on_write, on_end=_on_end)
