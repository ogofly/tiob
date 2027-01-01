/* LD_PRELOAD fault injection shim for tio persistence tests (Linux).
 *
 * Env:
 *   TIO_FI_PATH   substring of target path (required)
 *   TIO_FI_OP     write | fsync | rename   (default write)
 *   TIO_FI_ERRNO  errno to return (default EIO)
 *   TIO_FI_SKIP   matching calls to let succeed before failing (default 0)
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <unistd.h>

static unsigned char g_match[65536];
static int g_calls = 0;
static int g_inited = 0;

static int (*real_open)(const char *, int, ...) = 0;
static int (*real_openat)(int, const char *, int, ...) = 0;
static ssize_t (*real_write)(int, const void *, size_t) = 0;
static int (*real_fsync)(int) = 0;
static int (*real_fdatasync)(int) = 0;
static int (*real_fcntl)(int, int, ...) = 0;
static int (*real_close)(int) = 0;
static int (*real_rename)(const char *, const char *) = 0;
static int (*real_renameat)(int, const char *, int, const char *) = 0;

static void init_syms(void) {
    if (g_inited) return;
    real_open = dlsym(RTLD_NEXT, "open");
    real_openat = dlsym(RTLD_NEXT, "openat");
    real_write = dlsym(RTLD_NEXT, "write");
    real_fsync = dlsym(RTLD_NEXT, "fsync");
    real_fdatasync = dlsym(RTLD_NEXT, "fdatasync");
    real_fcntl = dlsym(RTLD_NEXT, "fcntl");
    real_close = dlsym(RTLD_NEXT, "close");
    real_rename = dlsym(RTLD_NEXT, "rename");
    real_renameat = dlsym(RTLD_NEXT, "renameat");
    g_inited = 1;
}

static int path_matches(const char *path) {
    const char *needle = getenv("TIO_FI_PATH");
    if (!path || !needle || !*needle) return 0;
    return strstr(path, needle) != 0;
}

static int op_is(const char *wanted) {
    const char *op = getenv("TIO_FI_OP");
    if (!op || !*op) op = "write";
    return strcmp(op, wanted) == 0;
}

static int should_fail(void) {
    const char *skip_s = getenv("TIO_FI_SKIP");
    int skip = skip_s ? atoi(skip_s) : 0;
    int n = g_calls++;
    return n >= skip;
}

static int fault_errno(void) {
    const char *e = getenv("TIO_FI_ERRNO");
    return (e && *e) ? atoi(e) : EIO;
}

int open(const char *path, int flags, ...) {
    init_syms();
    mode_t mode = 0;
    if (flags & (O_CREAT
#ifdef O_TMPFILE
                 | O_TMPFILE
#endif
                 )) {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    int fd = real_open(path, flags, mode);
    if (fd >= 0 && fd < 65536) g_match[fd] = (unsigned char)path_matches(path);
    return fd;
}

int openat(int dirfd, const char *path, int flags, ...) {
    init_syms();
    mode_t mode = 0;
    if (flags & (O_CREAT
#ifdef O_TMPFILE
                 | O_TMPFILE
#endif
                 )) {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    int fd = real_openat(dirfd, path, flags, mode);
    if (fd >= 0 && fd < 65536) g_match[fd] = (unsigned char)path_matches(path);
    return fd;
}

int close(int fd) {
    init_syms();
    if (fd >= 0 && fd < 65536) g_match[fd] = 0;
    return real_close(fd);
}

ssize_t write(int fd, const void *buf, size_t count) {
    init_syms();
    if (op_is("write") && fd >= 0 && fd < 65536 && g_match[fd]) {
        if (should_fail()) {
            errno = fault_errno();
            return -1;
        }
    }
    return real_write(fd, buf, count);
}

int fsync(int fd) {
    init_syms();
    if (op_is("fsync") && fd >= 0 && fd < 65536 && g_match[fd]) {
        if (should_fail()) {
            errno = fault_errno();
            return -1;
        }
    }
    return real_fsync(fd);
}

int fdatasync(int fd) {
    init_syms();
    if (op_is("fsync") && fd >= 0 && fd < 65536 && g_match[fd]) {
        if (should_fail()) {
            errno = fault_errno();
            return -1;
        }
    }
    return real_fdatasync ? real_fdatasync(fd) : real_fsync(fd);
}

int fcntl(int fd, int cmd, ...) {
    init_syms();
    va_list ap;
    va_start(ap, cmd);
    long arg = va_arg(ap, long);
    va_end(ap);
    if (op_is("fsync") && fd >= 0 && fd < 65536 && g_match[fd]) {
        int need_arg = 0;
        switch (cmd) {
#ifdef F_FULLFSYNC
        case F_FULLFSYNC:
#endif
        case F_SETFL:
        case F_SETFD:
        case F_SETLK:
        case F_SETLKW:
            need_arg = 1;
            break;
        default:
            need_arg = 0;
            break;
        }
        if (need_arg && should_fail()) {
            errno = fault_errno();
            return -1;
        }
    }
    return real_fcntl(fd, cmd, arg);
}

int rename(const char *oldpath, const char *newpath) {
    init_syms();
    if (op_is("rename") && path_matches(newpath)) {
        if (should_fail()) {
            errno = fault_errno();
            return -1;
        }
    }
    return real_rename(oldpath, newpath);
}

int renameat(int olddirfd, const char *oldpath, int newdirfd, const char *newpath) {
    init_syms();
    if (op_is("rename") && path_matches(newpath)) {
        if (should_fail()) {
            errno = fault_errno();
            return -1;
        }
    }
    return real_renameat(olddirfd, oldpath, newdirfd, newpath);
}
