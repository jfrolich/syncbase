// LD_PRELOAD: log every fsync and fdatasync, and make them slower.
//   SLOW_MS=n          each takes n ms longer
//   SLOW_ONLY=text     only those of paths that contain the text; SLOW_NOT=text: not those
//   SYNC_LOG=file      "<start us> <duration us> <pid> <tid> <thread> <call> <path>"
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
static long now(void) { struct timespec t; clock_gettime(CLOCK_REALTIME, &t); return t.tv_sec * 1000000L + t.tv_nsec / 1000; }
static int run(int fd, const char *name, int nr) {
    char link[64], path[512]; snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof path - 1); path[n < 0 ? 0 : n] = 0;
    long start = now();
    int r = syscall(nr, fd);
    const char *ms = getenv("SLOW_MS"), *only = getenv("SLOW_ONLY"), *not = getenv("SLOW_NOT"), *log = getenv("SYNC_LOG");
    if (ms && (!only || strstr(path, only)) && (!not || !strstr(path, not))) usleep(atoi(ms) * 1000);
    if (log) {
        char who[17] = "", line[800]; prctl(PR_GET_NAME, who); for (char *c = who; *c; c++) if (*c == ' ') *c = '_';
        int k = snprintf(line, sizeof line, "%ld %ld %d %ld %s %s %s\n", start, now() - start, getpid(), syscall(SYS_gettid), who, name, path);
        int f = open(log, O_WRONLY | O_CREAT | O_APPEND, 0644); if (f >= 0) { if (write(f, line, k)) {} close(f); }
    }
    return r;
}
int fsync(int fd) { return run(fd, "fsync", SYS_fsync); }
int fdatasync(int fd) { return run(fd, "fdatasync", SYS_fdatasync); }
