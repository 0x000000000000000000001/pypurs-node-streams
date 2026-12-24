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


def argv():
    return list(sys.argv)
