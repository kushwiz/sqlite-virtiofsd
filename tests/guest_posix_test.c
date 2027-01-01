#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <linux/falloc.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/xattr.h>
#include <unistd.h>

#ifndef RENAME_NOREPLACE
#define RENAME_NOREPLACE 1
#endif
#ifndef RENAME_EXCHANGE
#define RENAME_EXCHANGE 2
#endif
#ifndef SEEK_DATA
#define SEEK_DATA 3
#endif
#ifndef SEEK_HOLE
#define SEEK_HOLE 4
#endif

static void die(const char *msg, int line) {
    fprintf(stderr, "FAIL line %d: %s (errno=%d: %s)\n", line, msg, errno, strerror(errno));
    exit(1);
}

#define CHECK(cond, msg) do { if (!(cond)) die(msg, __LINE__); } while (0)

static long do_renameat2(int olddirfd, const char *oldpath, int newdirfd, const char *newpath, unsigned int flags) {
    return syscall(SYS_renameat2, olddirfd, oldpath, newdirfd, newpath, flags);
}

static ssize_t do_copy_file_range(int fd_in, loff_t *off_in, int fd_out, loff_t *off_out, size_t len, unsigned int flags) {
    return syscall(SYS_copy_file_range, fd_in, off_in, fd_out, off_out, len, flags);
}

struct worker_arg {
    const char *base;
    int tid;
};

static void *stress_worker(void *arg) {
    struct worker_arg *wa = (struct worker_arg *)arg;
    char path[256];
    char buf[4096];
    char rbuf[4096];

    for (int i = 0; i < 40; i++) {
        snprintf(path, sizeof(path), "%s/thr_%d_%d.dat", wa->base, wa->tid, i);
        memset(buf, (wa->tid * 37 + i) & 0xff, sizeof(buf));
        int fd = open(path, O_CREAT | O_RDWR | O_TRUNC, 0644);
        CHECK(fd >= 0, "thread open");
        CHECK(pwrite(fd, buf, sizeof(buf), 0) == (ssize_t)sizeof(buf), "thread pwrite");
        CHECK(pread(fd, rbuf, sizeof(rbuf), 0) == (ssize_t)sizeof(rbuf), "thread pread");
        CHECK(memcmp(buf, rbuf, sizeof(buf)) == 0, "thread verify");
        close(fd);
        CHECK(unlink(path) == 0, "thread unlink");
    }
    return NULL;
}

int main(int argc, char **argv) {
    const char *root = (argc > 1) ? argv[1] : "/workspace";
    char base[256];
    snprintf(base, sizeof(base), "%s/posix_suite", root);
    mkdir(base, 0755);

    char p1[512], p2[512], p3[512], d1[512], d2[512];
    struct stat st;

    // 1. mkdir / rmdir / nlink.
    snprintf(d1, sizeof(d1), "%s/d1", base);
    snprintf(d2, sizeof(d2), "%s/d2", base);
    CHECK(mkdir(d1, 0755) == 0, "mkdir d1");
    CHECK(mkdir(d2, 0755) == 0, "mkdir d2");
    CHECK(stat(base, &st) == 0 && st.st_nlink >= 4, "base nlink");
    CHECK(mkdir(d1, 0755) == -1 && errno == EEXIST, "mkdir EEXIST");

    // 2. open flags: O_CREAT|O_EXCL, O_APPEND, O_TRUNC, O_RDONLY, O_WRONLY.
    snprintf(p1, sizeof(p1), "%s/f1", d1);
    int fd = open(p1, O_CREAT | O_EXCL | O_RDWR, 0644);
    CHECK(fd >= 0, "open O_CREAT|O_EXCL");
    CHECK(open(p1, O_CREAT | O_EXCL | O_RDWR, 0644) == -1 && errno == EEXIST, "O_EXCL EEXIST");
    CHECK(pwrite(fd, "hello ", 6, 0) == 6, "pwrite hello");
    close(fd);

    fd = open(p1, O_WRONLY | O_APPEND);
    CHECK(fd >= 0, "open O_APPEND");
    CHECK(write(fd, "world", 5) == 5, "append world");
    close(fd);

    char tmp[64];
    fd = open(p1, O_RDONLY);
    CHECK(fd >= 0, "open O_RDONLY");
    CHECK(pread(fd, tmp, 64, 0) == 11 && memcmp(tmp, "hello world", 11) == 0, "read appended");
    close(fd);

    fd = open(p1, O_RDWR | O_TRUNC);
    CHECK(fd >= 0 && fstat(fd, &st) == 0 && st.st_size == 0, "O_TRUNC");
    close(fd);

    // 3. Sparse / fallocate / lseek SEEK_DATA / SEEK_HOLE / ENXIO.
    snprintf(p2, sizeof(p2), "%s/sparse.bin", base);
    fd = open(p2, O_CREAT | O_RDWR | O_TRUNC, 0644);
    CHECK(fd >= 0, "open sparse");
    CHECK(ftruncate(fd, 256 * 1024) == 0, "ftruncate grow");
    CHECK(lseek(fd, 0, SEEK_DATA) == -1 && errno == ENXIO, "SEEK_DATA empty ENXIO");
    CHECK(lseek(fd, 0, SEEK_HOLE) == 0, "SEEK_HOLE at 0");
    char pat[4096];
    memset(pat, 0x5a, sizeof(pat));
    CHECK(pwrite(fd, pat, sizeof(pat), 128 * 1024) == (ssize_t)sizeof(pat), "write at 128K");
    CHECK(lseek(fd, 0, SEEK_DATA) == 128 * 1024, "SEEK_DATA finds 128K");
    CHECK(lseek(fd, 128 * 1024, SEEK_HOLE) >= 128 * 1024 + (off_t)sizeof(pat), "SEEK_HOLE after data");
    CHECK(fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, 128 * 1024 + 512, 1024) == 0, "punch hole");
    char verify[4096];
    CHECK(pread(fd, verify, sizeof(verify), 128 * 1024) == (ssize_t)sizeof(verify), "read punched");
    for (int i = 0; i < 4096; i++) {
        unsigned char expect = (i >= 512 && i < 1536) ? 0 : 0x5a;
        CHECK((unsigned char)verify[i] == expect, "punch hole byte verify");
    }
    close(fd);

    // 4. copy_file_range (aligned 256 KiB CoW + unaligned).
    snprintf(p1, sizeof(p1), "%s/cfr_src.bin", base);
    snprintf(p2, sizeof(p2), "%s/cfr_dst.bin", base);
    size_t cfr_len = 256 * 1024;
    unsigned char *big = malloc(cfr_len);
    unsigned char *big_chk = malloc(cfr_len);
    CHECK(big && big_chk, "malloc cfr");
    for (size_t i = 0; i < cfr_len; i++) big[i] = (unsigned char)((i * 29 + 7) & 0xff);
    int fd_in = open(p1, O_CREAT | O_RDWR | O_TRUNC, 0644);
    int fd_out = open(p2, O_CREAT | O_RDWR | O_TRUNC, 0644);
    CHECK(fd_in >= 0 && fd_out >= 0, "open cfr files");
    CHECK(pwrite(fd_in, big, cfr_len, 0) == (ssize_t)cfr_len, "write cfr src");
    loff_t off_in = 0, off_out = 0;
    ssize_t copied = do_copy_file_range(fd_in, &off_in, fd_out, &off_out, cfr_len, 0);
    if (copied >= 0) {
        CHECK((size_t)copied == cfr_len, "cfr aligned len");
        CHECK(pread(fd_out, big_chk, cfr_len, 0) == (ssize_t)cfr_len, "read cfr dst");
        CHECK(memcmp(big, big_chk, cfr_len) == 0, "cfr aligned verify");
        off_in = 123;
        off_out = 777;
        ssize_t ua = do_copy_file_range(fd_in, &off_in, fd_out, &off_out, 5000, 0);
        CHECK(ua == 5000, "cfr unaligned len");
        CHECK(pread(fd_out, big_chk, 5000, 777) == 5000, "read cfr ua");
        CHECK(memcmp(big + 123, big_chk, 5000) == 0, "cfr unaligned verify");
    } else {
        CHECK(errno == ENOSYS || errno == EXDEV, "cfr unsupported errno");
        printf("NOTE: kernel copy_file_range returned errno=%d, skipped\n", errno);
    }
    close(fd_in);
    close(fd_out);
    free(big);
    free(big_chk);

    // 5. killpriv (06755 cleared on write, 02644 preserved).
    snprintf(p1, sizeof(p1), "%s/suid.bin", base);
    fd = open(p1, O_CREAT | O_RDWR | O_TRUNC, 0644);
    CHECK(fd >= 0, "open suid");
    CHECK(fchmod(fd, 06755) == 0, "chmod 06755");
    CHECK(pwrite(fd, "x", 1, 0) == 1, "write suid");
    CHECK(fstat(fd, &st) == 0 && (st.st_mode & 07777) == 00755, "killpriv cleared 06755");
    close(fd);

    snprintf(p2, sizeof(p2), "%s/mand.bin", base);
    fd = open(p2, O_CREAT | O_RDWR | O_TRUNC, 0644);
    CHECK(fd >= 0, "open mand");
    CHECK(fchmod(fd, 02644) == 0, "chmod 02644");
    CHECK(pwrite(fd, "x", 1, 0) == 1, "write mand");
    CHECK(fstat(fd, &st) == 0 && (st.st_mode & 07777) == 02644, "killpriv kept 02644");
    close(fd);

    // 6. Hardlinks, unlink-while-open, symlinks.
    snprintf(p1, sizeof(p1), "%s/orig.txt", base);
    snprintf(p2, sizeof(p2), "%s/hard.txt", base);
    snprintf(p3, sizeof(p3), "%s/sym.txt", base);
    fd = open(p1, O_CREAT | O_RDWR | O_TRUNC, 0644);
    CHECK(fd >= 0 && pwrite(fd, "alive", 5, 0) == 5, "create orig");
    CHECK(link(p1, p2) == 0, "link");
    CHECK(stat(p1, &st) == 0 && st.st_nlink == 2, "nlink 2");
    CHECK(unlink(p1) == 0 && unlink(p2) == 0, "unlink both while open");
    CHECK(pread(fd, tmp, 5, 0) == 5 && memcmp(tmp, "alive", 5) == 0, "read unlinked open");
    close(fd);

    CHECK(symlink("/nonexistent/target", p3) == 0, "symlink");
    char lbuf[128];
    ssize_t ln = readlink(p3, lbuf, sizeof(lbuf) - 1);
    CHECK(ln == 19, "readlink len");
    lbuf[ln] = '\0';
    CHECK(strcmp(lbuf, "/nonexistent/target") == 0, "readlink match");
    CHECK(unlink(p3) == 0, "unlink symlink");

    // 7. rename & renameat2 (NOREPLACE / EXCHANGE).
    snprintf(p1, sizeof(p1), "%s/ra", d1);
    snprintf(p2, sizeof(p2), "%s/rb", d2);
    fd = open(p1, O_CREAT | O_RDWR | O_TRUNC, 0644);
    CHECK(fd >= 0 && write(fd, "A", 1) == 1, "write ra");
    close(fd);
    fd = open(p2, O_CREAT | O_RDWR | O_TRUNC, 0644);
    CHECK(fd >= 0 && write(fd, "B", 1) == 1, "write rb");
    close(fd);
    CHECK(do_renameat2(AT_FDCWD, p1, AT_FDCWD, p2, RENAME_NOREPLACE) == -1 && errno == EEXIST, "RENAME_NOREPLACE EEXIST");
    CHECK(do_renameat2(AT_FDCWD, p1, AT_FDCWD, p2, RENAME_EXCHANGE) == 0, "RENAME_EXCHANGE");
    fd = open(p1, O_RDONLY);
    CHECK(fd >= 0 && read(fd, tmp, 1) == 1 && tmp[0] == 'B', "exchange p1=B");
    close(fd);
    fd = open(p2, O_RDONLY);
    CHECK(fd >= 0 && read(fd, tmp, 1) == 1 && tmp[0] == 'A', "exchange p2=A");
    close(fd);

    // 8. xattrs.
    CHECK(setxattr(p1, "user.k", "v1", 2, XATTR_CREATE) == 0, "setxattr create");
    CHECK(setxattr(p1, "user.k", "v2", 2, XATTR_REPLACE) == 0, "setxattr replace");
    CHECK(getxattr(p1, "user.k", tmp, sizeof(tmp)) == 2 && memcmp(tmp, "v2", 2) == 0, "getxattr");
    CHECK(listxattr(p1, tmp, sizeof(tmp)) >= 7, "listxattr");
    CHECK(removexattr(p1, "user.k") == 0, "removexattr");
    CHECK(getxattr(p1, "user.k", tmp, sizeof(tmp)) == -1 && errno == ENODATA, "getxattr ENODATA");

    // 9. NAME_MAX (255 ok, 256 ENAMETOOLONG).
    char name255[256], name256[257];
    memset(name255, 'n', 255); name255[255] = '\0';
    memset(name256, 'n', 256); name256[256] = '\0';
    snprintf(p1, sizeof(p1), "%s/%s", base, name255);
    fd = open(p1, O_CREAT | O_RDWR, 0644);
    CHECK(fd >= 0, "NAME_MAX 255 open");
    close(fd);
    CHECK(unlink(p1) == 0, "NAME_MAX 255 unlink");
    snprintf(p2, sizeof(p2), "%s/%s", base, name256);
    CHECK(open(p2, O_CREAT | O_RDWR, 0644) == -1 && errno == ENAMETOOLONG, "NAME_MAX 256 ENAMETOOLONG");

    // 10. statvfs / fsync / syncfs.
    struct statvfs vfs;
    CHECK(statvfs(base, &vfs) == 0 && vfs.f_bsize == 4096, "statvfs");
    fd = open(base, O_RDONLY);
    CHECK(fd >= 0, "open base dir");
    CHECK(fsync(fd) == 0, "fsync dir");
    CHECK(syscall(SYS_syncfs, fd) == 0, "syncfs");
    close(fd);

    // 11. 4-thread concurrent stress.
    pthread_t th[4];
    struct worker_arg wa[4];
    for (int i = 0; i < 4; i++) {
        wa[i].base = base;
        wa[i].tid = i;
        CHECK(pthread_create(&th[i], NULL, stress_worker, &wa[i]) == 0, "pthread_create");
    }
    for (int i = 0; i < 4; i++) {
        CHECK(pthread_join(th[i], NULL) == 0, "pthread_join");
    }

    printf("ALL_POSIX_SYSCALL_TESTS_PASSED\n");
    return 0;
}
