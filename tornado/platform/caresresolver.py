import pycares  # type: ignore
import socket

from tornado.concurrent import Future
from tornado import gen
from tornado.ioloop import IOLoop
from tornado.netutil import Resolver, is_valid_ip

import typing

if typing.TYPE_CHECKING:
    from typing import Generator, Any, List, Tuple, Dict  # noqa: F401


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

    def _cares_error(self, error: typing.Any, host: str) -> OSError:
        try:
            message = pycares.errno.strerror(error)
        except Exception:
            message = str(error)
        return OSError(
            "C-Ares returned error %s: %s while resolving %s" % (error, message, host)
        )

    def _extract_addresses(self, result: typing.Any) -> "List[str]":
        """Extract address strings from a pycares result object."""
        if result is None:
            return []
        nodes = getattr(result, "nodes", None)
        if nodes is None:
            addresses = getattr(result, "addresses", None)
            if addresses is not None:
                if isinstance(addresses, (str, bytes)):
                    addresses = [addresses]
                result_addresses = []
                for address in addresses:
                    if isinstance(address, tuple) and address:
                        address = address[0]
                    if isinstance(address, bytes):
                        address = address.decode()
                    result_addresses.append(address)
                return result_addresses
            nodes = result
        if not isinstance(nodes, (list, tuple)):
            nodes = [nodes]
        addresses = []
        for node in nodes:
            if isinstance(node, str):
                addresses.append(node)
                continue
            address = getattr(node, "address", None)
            if address is None:
                address = getattr(node, "sockaddr", None)
            if address is None:
                address = getattr(node, "addr", None)
            if address is None and isinstance(node, (list, tuple)):
                if len(node) >= 5:
                    address = node[4]
                elif len(node) >= 2:
                    address = node[1]
                elif len(node) == 1:
                    address = node[0]
            if isinstance(address, tuple) and address:
                address = address[0]
            if isinstance(address, bytes):
                address = address.decode()
            if address:
                addresses.append(address)
        return addresses

    @gen.coroutine
    def _query_addresses(
        self, host: str, family: int
    ) -> "Generator[Any, Any, List[str]]":
        # pycares versions without getaddrinfo can use query for A/AAAA.
        query_types = []
        if family in (socket.AF_UNSPEC, socket.AF_INET):
            query_types.append(getattr(pycares, "ARES_QUERY_A", 1))
        if family in (socket.AF_UNSPEC, socket.AF_INET6):
            query_types.append(getattr(pycares, "ARES_QUERY_AAAA", 28))
        addresses = []  # type: List[str]
        last_error = None
        for query_type in query_types:
            fut = Future()  # type: Future[Tuple[Any, Any]]
            self.channel.query(
                host,
                query_type,
                lambda result, error: fut.set_result((result, error)),
            )
            result, error = yield fut
            if error:
                last_error = error
            elif result is not None:
                addresses.extend(self._extract_addresses(result))
        if not addresses and last_error is not None:
            raise self._cares_error(last_error, host)
        return addresses

    @gen.coroutine
    def resolve(
        self, host: str, port: int, family: int = 0
    ) -> "Generator[Any, Any, List[Tuple[int, Any]]]":
        if is_valid_ip(host):
            addresses = [host]
        elif hasattr(self.channel, "gethostbyname"):
            # gethostbyname doesn't take callback as a kwarg
            fut = Future()  # type: Future[Tuple[Any, Any]]
            self.channel.gethostbyname(
                host, family, lambda result, error: fut.set_result((result, error))
            )
            result, error = yield fut
            if error:
                raise self._cares_error(error, host)
            addresses = result.addresses
        else:
            addresses = []
            if hasattr(self.channel, "query"):
                try:
                    addresses = yield self._query_addresses(host, family)
                except TypeError:
                    # The pycares API may have changed again; try getaddrinfo.
                    addresses = []
            if not addresses and hasattr(self.channel, "getaddrinfo"):
                fut = Future()  # type: Future[Tuple[Any, Any]]
                try:
                    self.channel.getaddrinfo(
                        host,
                        port,
                        lambda result, error: fut.set_result((result, error)),
                    )
                except TypeError:
                    pass
                else:
                    result, error = yield fut
                    if error:
                        raise self._cares_error(error, host)
                    addresses = self._extract_addresses(result)
            if not addresses:
                # Last resort for pycares versions that no longer expose a
                # usable hostname resolution API.
                raw_addrinfo = yield self.io_loop.run_in_executor(
                    None, socket.getaddrinfo, host, port, family, socket.SOCK_STREAM
                )
                result = []
                for info in raw_addrinfo:
                    result.append((typing.cast(int, info[0]), info[4]))
                return result
        addrinfo = []
        for address in addresses:
            if "." in address:
                address_family = socket.AF_INET
            elif ":" in address:
                address_family = socket.AF_INET6
            else:
                address_family = socket.AF_UNSPEC
            if family != socket.AF_UNSPEC and family != address_family:
                continue
            addrinfo.append((typing.cast(int, address_family), (address, port)))
        if not addrinfo:
            raise OSError("No addresses found while resolving %s" % host)
        return addrinfo
