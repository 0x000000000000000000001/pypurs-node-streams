# pypurs: raw
import sys


def createReadStream(file_path):
    def _eff():
        st = sys.modules["_pypurs_stream_cls"]()
        with open(file_path, "rb") as f:
            st.push_bytes(f.read())
        st.push_bytes(None)
        return st

    return _eff


def createWriteStream(file_path):
    def _eff():
        fh = open(file_path, "wb")

        def _on_write(_st, raw):
            fh.write(raw)

        def _on_end(st):
            fh.close()
            st.push_bytes(None)

        return sys.modules["_pypurs_stream_cls"](on_write=_on_write, on_end=_on_end)

    return _eff
