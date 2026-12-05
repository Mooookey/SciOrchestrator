"""Wait for queue commits on the Windows control host."""

from contextlib import contextmanager
import ctypes
from ctypes import wintypes


@contextmanager
def changed_in(directory):
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    start = kernel.FindFirstChangeNotificationW
    start.argtypes = (wintypes.LPCWSTR, wintypes.BOOL, wintypes.DWORD)
    start.restype = wintypes.HANDLE
    advance = kernel.FindNextChangeNotification
    advance.argtypes = (wintypes.HANDLE,)
    close = kernel.FindCloseChangeNotification
    close.argtypes = (wintypes.HANDLE,)
    wait = kernel.WaitForSingleObject
    wait.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    handle = start(str(directory), False, 0x19)
    if handle == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())

    def change(seconds):
        status = wait(handle, max(0, int(seconds * 1000)))
        if status == 258:
            return False
        if status != 0 or not advance(handle):
            raise ctypes.WinError(ctypes.get_last_error())
        return True

    try:
        yield change
    finally:
        close(handle)
