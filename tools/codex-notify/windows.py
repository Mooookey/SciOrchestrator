"""Windows event handles and a directory subscription for the notifier."""

import ctypes as ct
from ctypes import wintypes as w
import msvcrt
import os


class Overlapped(ct.Structure):
    _fields_ = [('internal', ct.c_size_t), ('internal_high', ct.c_size_t),
                ('offset', w.DWORD), ('offset_high', w.DWORD), ('event', w.HANDLE)]


kernel = ct.WinDLL('kernel32', use_last_error=True)


def binding(name, result, *arguments):
    function = getattr(kernel, name)
    function.argtypes = arguments
    function.restype = result
    return function


create_mutex = binding('CreateMutexW', w.HANDLE, w.LPVOID, w.BOOL, w.LPCWSTR)
release_mutex = binding('ReleaseMutex', w.BOOL, w.HANDLE)
create_event = binding('CreateEventW', w.HANDLE, w.LPVOID, w.BOOL, w.BOOL, w.LPCWSTR)
set_event = binding('SetEvent', w.BOOL, w.HANDLE)
reset_event = binding('ResetEvent', w.BOOL, w.HANDLE)
close_handle = binding('CloseHandle', w.BOOL, w.HANDLE)
wait_multiple = binding('WaitForMultipleObjects', w.DWORD, w.DWORD, ct.POINTER(w.HANDLE),
                        w.BOOL, w.DWORD)
create_file = binding('CreateFileW', w.HANDLE, w.LPCWSTR, w.DWORD, w.DWORD, w.LPVOID,
                      w.DWORD, w.DWORD, w.HANDLE)
read_changes = binding('ReadDirectoryChangesW', w.BOOL, w.HANDLE, w.LPVOID, w.DWORD, w.BOOL,
                       w.DWORD, w.LPVOID, ct.POINTER(Overlapped), w.LPVOID)
io_result = binding('GetOverlappedResult', w.BOOL, w.HANDLE, ct.POINTER(Overlapped),
                    ct.POINTER(w.DWORD), w.BOOL)
cancel_io = binding('CancelIoEx', w.BOOL, w.HANDLE, ct.POINTER(Overlapped))


def checked(value):
    if not value or value == ct.c_void_p(-1).value:
        raise ct.WinError(ct.get_last_error())
    return value


def wait(*handles, timeout=None):
    millis = 0xFFFFFFFF if timeout is None else max(0, round(timeout * 1000))
    result = wait_multiple(len(handles), (w.HANDLE * len(handles))(*handles), False, millis)
    if result == 0x102:
        return None
    if 0x80 <= result < 0x80 + len(handles):
        return result - 0x80  # The former mutex owner exited. This caller now owns it.
    if result >= len(handles):
        raise ct.WinError(ct.get_last_error())
    return result


class Handle:
    def __init__(self, value):
        self.value = checked(value)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        close_handle(self.value)

    def wait(self, timeout=None):
        return wait(self.value, timeout=timeout) is not None


class Event(Handle):
    def __init__(self, name=None):
        super().__init__(create_event(None, True, False, name))

    def set(self):
        checked(set_event(self.value))

    def reset(self):
        checked(reset_event(self.value))


class Mutex(Handle):
    def __init__(self, name):
        super().__init__(create_mutex(None, False, name))

    def release(self):
        checked(release_mutex(self.value))


def open_journal(path):
    # Share reads, writes and deletion with Codex while following its journal.
    handle = checked(create_file(str(path), 0x80000000, 7, None, 3, 0x80, None))
    try:
        descriptor = msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
    except OSError:
        close_handle(handle)
        raise
    return os.fdopen(descriptor, 'rb')


class DirectoryChanges:
    def __init__(self, directory):
        self.directory = directory

    def __enter__(self):
        # FILE_LIST_DIRECTORY, share all, OPEN_EXISTING, BACKUP_SEMANTICS | OVERLAPPED.
        self.handle = checked(create_file(str(self.directory), 1, 7, None, 3, 0x42000000, None))
        try:
            self.event = Event()
        except OSError:
            close_handle(self.handle)
            raise
        self.buffer = ct.create_string_buffer(65536)
        self.operation = Overlapped(event=self.event.value)
        self.pending = False
        return self

    def arm(self):
        self.event.reset()
        # File names, sizes and last-write times can all signal a new journal record.
        ok = read_changes(self.handle, self.buffer, len(self.buffer), False, 0x19, None,
                          ct.byref(self.operation), None)
        if not ok and ct.get_last_error() != 997:  # ERROR_IO_PENDING
            raise ct.WinError(ct.get_last_error())
        self.pending = True

    def complete(self):
        self.pending = False
        size = w.DWORD()
        ok = io_result(self.handle, ct.byref(self.operation), ct.byref(size), False)
        if not ok and ct.get_last_error() not in (234, 1022):
            raise ct.WinError(ct.get_last_error())
        # On buffer overflow we still reread the journal from the last byte offset.

    def __exit__(self, *_):
        if self.pending:
            cancel_io(self.handle, ct.byref(self.operation))
            io_result(self.handle, ct.byref(self.operation), ct.byref(w.DWORD()), True)
        close_handle(self.handle)
        self.event.__exit__()
