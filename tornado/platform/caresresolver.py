import pycares  # type: ignore
import socket

from tornado.concurrent import Future
from tornado import gen
from tornado.ioloop import IOLoop
from tornado.netutil import Resolver, is_valid_ip

import typing
from typing import Any, Generator, List, Tuple

if typing.TYPE_CHECKING:
    from typing import Dict  # noqa: F401


def _cares_error_message(error: Any) -> str:
    """Get a human-readable message for a pycares error code."""
    try:
        return pycares.errno.strerror(error)
    except (AttributeError, TypeError, ValueError):
        return str(error)


def _family_for_address(address: str) -> int:
    """Return the socket family implied by an IP address string."""
    if "." in address:
        return socket.AF_INET
    if ":" in address:
        return socket.AF_INET6
    return socket.AF_UNSPEC


def _getaddrinfo_addresses(result: Any) -> List[Tuple[int, str]]:
    """Convert a pycares getaddrinfo result to (family, address) pairs."""
    nodes = getattr(result, "nodes", None)
    if nodes is None:
        nodes = getattr(result, "addresses", None)
    if nodes is None:
        nodes = result if isinstance(result, (list, tuple)) else [result]
    addresses = []
    for node in nodes:
        if isinstance(node, str):
            family = _family_for_address(node)
            address = node  # type: Any
        elif isinstance(node, (list, tuple)):
            if len(node) >= 5:
                family, _, _, _, address = node[:5]
            elif len(node) == 2:
                family, address = node
            else:
                continue
        else:
            family = getattr(node, "ai_family", getattr(node, "family", None))
            address = getattr(node, "ai_addr", None)
            if address is None:
                address = getattr(node, "sockaddr", None)
            if address is None:
                address = getattr(node, "address", None)
        if isinstance(address, (list, tuple)):
            if not address:
                continue
            address = address[0]
        elif isinstance(address, (bytes, bytearray)):
            try:
                if len(address) == 4:
                    address = socket.inet_ntop(socket.AF_INET, bytes(address))
                elif len(address) == 16:
                    address = socket.inet_ntop(socket.AF_INET6, bytes(address))
                else:
                    continue
            except (OSError, ValueError):
                continue
        if not isinstance(address, str):
            continue
        if family is None:
            family = _family_for_address(address)
        addresses.append((int(family), address))
    return addresses


class CaresResolver(Resolver):
    """Name resolver based on the c-ares library.

    This is a non-blocking and non-threaded resolver.  It may not produce the
    same results as the system resolver, but can be used for non-blocking
    resolution when threads cannot be used.

    ``pycares`` will not return a mix of ``AF_INET`` and ``AF_INET6`` when
    ``family`` is ``AF_UNSPEC``, so it is only recommended for use in
    ``AF_INET`` (i.e. IPv4).  This is the default for
    ``tornado.simple_httpclient``, but other libraries may default to
    ``AF_UNSPEC``.

    .. versionchanged:: 5.0
       The ``io_loop`` argument (deprecated since version 4.1) has been removed.

    .. deprecated:: 6.2
       This class is deprecated and will be removed in Tornado 7.0. Use the default
       thread-based resolver instead.
    """

    def initialize(self) -> None:
        self.io_loop = IOLoop.current()
        self.channel = pycares.Channel(sock_state_cb=self._sock_state_cb)
        self.fds = {}  # type: Dict[int, int]

    def _sock_state_cb(self, fd: int, readable: bool, writable: bool) -> None:
        state = (IOLoop.READ if readable else 0) | (IOLoop.WRITE if writable else 0)
        if not state:
            self.io_loop.remove_handler(fd)
            del self.fds[fd]
        elif fd in self.fds:
            self.io_loop.update_handler(fd, state)
            self.fds[fd] = state
        else:
            self.io_loop.add_handler(fd, self._handle_events, state)
            self.fds[fd] = state

    def _handle_events(self, fd: int, events: int) -> None:
        read_fd = pycares.ARES_SOCKET_BAD
        write_fd = pycares.ARES_SOCKET_BAD
        if events & IOLoop.READ:
            read_fd = fd
        if events & IOLoop.WRITE:
            write_fd = fd
        self.channel.process_fd(read_fd, write_fd)

    @gen.coroutine
    def resolve(
        self, host: str, port: int, family: int = 0
    ) -> "Generator[Any, Any, List[Tuple[int, Any]]]":
        if is_valid_ip(host):
            addresses = [(_family_for_address(host), host)]
        else:
            fut = Future()  # type: Future[Tuple[Any, Any]]
            if hasattr(self.channel, "getaddrinfo"):
                # pycares 5 removed gethostbyname in favor of getaddrinfo.
                self.channel.getaddrinfo(
                    host,
                    port,
                    lambda result, error: fut.set_result((result, error)),
                    family=family,
                    type=socket.SOCK_STREAM,
                )
                result, error = yield fut
                if error:
                    raise OSError(
                        "C-Ares returned error %s: %s while resolving %s"
                        % (error, _cares_error_message(error), host)
                    )
                addresses = _getaddrinfo_addresses(result)
            else:
                # gethostbyname doesn't take callback as a kwarg
                self.channel.gethostbyname(
                    host, family, lambda result, error: fut.set_result((result, error))
                )
                result, error = yield fut
                if error:
                    raise OSError(
                        "C-Ares returned error %s: %s while resolving %s"
                        % (error, _cares_error_message(error), host)
                    )
                addresses = [
                    (_family_for_address(address), address)
                    for address in result.addresses
                ]
        addrinfo = []
        for address_family, address in addresses:
            if family != socket.AF_UNSPEC and family != address_family:
                raise OSError(
                    "Requested socket family %d but got %d" % (family, address_family)
                )
            addrinfo.append((typing.cast(int, address_family), (address, port)))
        return addrinfo
