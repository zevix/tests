from typing import Callable, Optional, Dict, List
import socket, threading
import msgpack


class UdpValue:
    # Site-local multicast (administratively scoped)
    _MCAST_GRP = "239.255.77.77"
    _PORT = 7777

    _rx_sock = None
    _tx_sock = None
    _rx_thread = None
    _lock = threading.Lock()
    _handlers: Dict[str, List[Callable[[str], None]]] = {}
    _values: Dict[str, Optional[str]] = {}

    def __init__(self, key: str):
        self.key = key
        self._ensure_sockets()

    @classmethod
    def _ensure_sockets(cls):
        with cls._lock:
            if cls._rx_sock:
                return

            # RX: multiple processes can bind same UDP port with SO_REUSEADDR
            rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
            rx.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            rx.bind(("", cls._PORT))  # bind all ifaces on port 7777

            # Join multicast group on loopback interface
            mreq = socket.inet_aton(cls._MCAST_GRP) + socket.inet_aton("127.0.0.1")
            rx.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)

            # TX: multicast to group, loop back to local receivers
            tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
            tx.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
            tx.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
            tx.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton("127.0.0.1"))

            cls._rx_sock, cls._tx_sock = rx, tx
            cls._rx_thread = threading.Thread(target=cls._rx_loop, daemon=True)
            cls._rx_thread.start()

    @classmethod
    def _rx_loop(cls):
        while True:
            data, _addr = cls._rx_sock.recvfrom(65535)
            try:
                key, val = msgpack.unpackb(data, raw=False)
            except Exception:
                continue
            if not isinstance(key, str):
                continue
            if val is not None and not isinstance(val, str):
                val = str(val)

            with cls._lock:
                old = cls._values.get(key)
                cls._values[key] = val
                handlers = list(cls._handlers.get(key, []))

            if val != old:
                for h in handlers:
                    try:
                        h(val)
                    except Exception:
                        pass

    def get(self, default: Optional[str] = None) -> Optional[str]:
        with type(self)._lock:
            return type(self)._values.get(self.key, default)

    def set(self, val: Optional[str]) -> None:
        if val is not None and not isinstance(val, str):
            val = str(val)

        payload = msgpack.packb((self.key, val), use_bin_type=True)
        type(self)._tx_sock.sendto(payload, (type(self)._MCAST_GRP, type(self)._PORT))

    def on_change(self, handler: Callable[[str], None]) -> None:
        with type(self)._lock:
            type(self)._handlers.setdefault(self.key, []).append(handler)


# demo
def my_handler(v: str):
    print("changed ->", v)


if __name__ == "__main__":
    v = UdpValue("entry_name")
    print("initial:", v.get())
    v.on_change(my_handler)
    while True:
        s = input("Entry Value (empty to exit) > ")
        if not s:
            break
        v.set(s)
