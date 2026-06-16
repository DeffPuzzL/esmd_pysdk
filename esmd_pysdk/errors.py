from __future__ import annotations

from typing import Iterable, Optional


class ESMDError(Exception):
    pass


ErrNoDataFound = ESMDError("no data be found")
ErrWriteSizeNotMatch = ESMDError("write size not match")
ErrReadSizeNotMatch = ESMDError("read size not match")
ErrInvalidTopicName = ESMDError("invalid topic name")
ErrHashSlotIsFull = ESMDError("no enough hash slots")
ErrUnAckSizeExceeded = ESMDError("unack exceeded limit")
ErrSessionClosed = ESMDError("session closed")
ErrNetException = ESMDError("read or write exception")
ErrMessageTooLarge = ESMDError("message too large")
ErrServerShutDown = ESMDError("system will shutdown shortly")


class Error(Exception):
    def __init__(self, err: Exception, net: bool = False):
        super().__init__(str(err))
        self.err = err
        self.net = net

    def is_net(self) -> bool:
        return self.net

    def is_(self, err: Exception) -> bool:
        if self.err is None:
            return False
        return isinstance(self.err, type(err)) or str(self.err) == str(err)


def new_error(err: Optional[Exception], net: bool = False) -> Optional[Error]:
    if err is None:
        return None
    return Error(err, net=net)


def is_net_err(err: Optional[Exception]) -> bool:
    if err is None:
        return False
    msg = str(err)
    return (
        "use of closed network connection" in msg
        or "read: connection reset" in msg
        or "connection reset" in msg
        or "broken pipe" in msg
        or "i/o timeout" in msg
        or "connection refused" in msg
        or msg == str(ErrServerShutDown)
        or isinstance(err, (ConnectionResetError, ConnectionAbortedError, ConnectionError))
    )


def get_errors(errs: Iterable[Optional[Exception]]) -> Optional[Exception]:
    for err in errs:
        if err is not None:
            return err
    return None
