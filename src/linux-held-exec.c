#define _GNU_SOURCE
#include "linux-execution-domain.h"
#include <dirent.h>
#include <linux/audit.h>
#include <linux/capability.h>
#include <linux/filter.h>
#include <linux/prctl.h>
#include <linux/seccomp.h>
#ifndef PI_SPEC_AUTHORITY_ONLY
#define PI_SPEC_AUTHORITY_ONLY 0
#endif
#ifndef PI_HELD_BRIDGE_BYTES
#define PI_HELD_BRIDGE_BYTES (1024 * 1024)
#endif
#ifndef PI_HELD_LINE_BYTES
#define PI_HELD_LINE_BYTES 32768
#endif
#ifndef PI_HELD_POLL_MS
#define PI_HELD_POLL_MS 5000
#endif
#include <ctype.h>
#include <endian.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <limits.h>
#include <linux/kcmp.h>
#include <linux/magic.h>
#include <linux/mount.h>
#include <linux/openat2.h>
#include <net/if.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/auxv.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/mount.h>
#include <sys/prctl.h>
#include <sys/ptrace.h>
#include <sys/resource.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <sys/user.h>
#include <sys/vfs.h>
#include <sys/utsname.h>
#include <sys/wait.h>
#include <unistd.h>
#ifdef __PIC__
#include <dlfcn.h>
#include <spawn.h>
extern char **environ;
#endif

static const long options = PTRACE_O_TRACEFORK | PTRACE_O_TRACEVFORK |
                            PTRACE_O_TRACECLONE | PTRACE_O_TRACEEXEC;

/* Weak Node-API imports let the standalone helper and filesystem addon share this source. */
typedef void *napi_env;
typedef void *napi_value;
typedef void *napi_callback_info;
typedef napi_value (*napi_callback)(napi_env, napi_callback_info);
extern int napi_get_cb_info(napi_env, napi_callback_info, size_t *, napi_value *, napi_value *,
                            void **) __attribute__((weak));
extern int napi_get_value_int32(napi_env, napi_value, int32_t *) __attribute__((weak));
extern int napi_get_buffer_info(napi_env, napi_value, void **, size_t *) __attribute__((weak));
extern int napi_create_int32(napi_env, int32_t, napi_value *) __attribute__((weak));
extern int napi_create_function(napi_env, const char *, size_t, napi_callback, void *, napi_value *)
    __attribute__((weak));
extern int napi_get_undefined(napi_env, napi_value *) __attribute__((weak));
extern int napi_call_function(napi_env, napi_value, napi_value, size_t, const napi_value *,
                              napi_value *) __attribute__((weak));
static __thread int startup_gate[2] = {-1, -1};
static __thread pid_t startup_observer;
static pthread_once_t startup_registration = PTHREAD_ONCE_INIT;
static int startup_registered;

static void startup_child(void) {
  if (startup_gate[0] < 0 || startup_observer <= 0)
    return;
  pid_t pid = getpid();
  char ready;
  struct pollfd channel = {.fd = startup_gate[0], .events = POLLIN};
  /* Only async-signal-safe operations here, before libuv's original child
   * setup. A missing observer leaves the original exec and its error channel
   * intact. */
  if (!prctl(PR_SET_PTRACER, (unsigned long)startup_observer, 0, 0, 0)) {
    if (send(channel.fd, &pid, sizeof(pid), MSG_NOSIGNAL) == sizeof(pid)) {
      int status;
      do {
        status = poll(&channel, 1, PI_HELD_POLL_MS);
      } while (status < 0 && errno == EINTR);
      if (status > 0 && read(channel.fd, &ready, 1) != 1)
        ready = 0;
    }
    (void)prctl(PR_SET_PTRACER, 0, 0, 0, 0);
  }
  close(startup_gate[0]);
  startup_gate[0] = -1;
}

static void register_startup(void) {
  startup_registered = pthread_atfork(NULL, NULL, startup_child) == 0;
}

/* One detached read-only mount tree per capture. The raw child never enters
 * libc's atfork launch gate and uses no allocator, stdio, or inherited locks.
 */
static int readonly_root_direct_ex(pid_t *out_child) {
  int channel[2];
  int descriptor = -1;
  int error = 0;
  int status = 0;
  char uid[48];
  char gid[48];
  int uid_length = snprintf(uid, sizeof(uid), "0 %u 1\n", getuid());
  int gid_length = snprintf(gid, sizeof(gid), "0 %u 1\n", getgid());
  if (out_child)
    *out_child = -1;
  if (socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, channel))
    return -1;
  pid_t parent = getpid();
  pid_t child = syscall(SYS_clone, SIGCHLD, 0, NULL, NULL, 0);
  if (child == 0) {
    close(channel[0]);
    if (syscall(SYS_prctl, PR_SET_PDEATHSIG, SIGKILL, 0, 0, 0) || getppid() != parent ||
        syscall(SYS_unshare, CLONE_NEWUSER | CLONE_NEWNS)) {
      error = errno ? errno : ECHILD;
      goto publish;
    }
    const char *names[] = {"/proc/self/uid_map", "/proc/self/setgroups", "/proc/self/gid_map"};
    const char *values[] = {uid, "deny", gid};
    int lengths[] = {uid_length, 4, gid_length};
    for (unsigned i = 0; i < 3; i++) {
      int fd = syscall(SYS_openat, AT_FDCWD, names[i], O_WRONLY | O_CLOEXEC, 0);
      if (fd < 0) {
        if (i == 1 && errno == ENOENT)
          continue;
        error = errno;
        goto publish;
      }
      ssize_t count = syscall(SYS_write, fd, values[i], lengths[i]);
      error = count == lengths[i] ? 0 : errno ? errno : EIO;
      close(fd);
      if (error)
        goto publish;
    }
    if (syscall(SYS_mount, NULL, "/", NULL, MS_REC | MS_PRIVATE, NULL)) {
      error = errno;
      goto publish;
    }
    descriptor =
        syscall(SYS_open_tree, AT_FDCWD, "/", OPEN_TREE_CLONE | OPEN_TREE_CLOEXEC | AT_RECURSIVE);
    if (descriptor < 0) {
      error = errno;
      goto publish;
    }
    struct mount_attr attributes = {.attr_set = MOUNT_ATTR_RDONLY};
    if (syscall(SYS_mount_setattr, descriptor, "", AT_EMPTY_PATH | AT_RECURSIVE, &attributes,
                sizeof(attributes)))
      error = errno;
  publish:;
    char control[CMSG_SPACE(sizeof(descriptor))] = {0};
    struct iovec data = {.iov_base = &error, .iov_len = sizeof(error)};
    struct msghdr message = {.msg_iov = &data, .msg_iovlen = 1};
    if (!error) {
      message.msg_control = control;
      message.msg_controllen = sizeof(control);
      struct cmsghdr *header = CMSG_FIRSTHDR(&message);
      header->cmsg_level = SOL_SOCKET;
      header->cmsg_type = SCM_RIGHTS;
      header->cmsg_len = CMSG_LEN(sizeof(descriptor));
      *(int *)CMSG_DATA(header) = descriptor;
    }
    (void)syscall(SYS_sendmsg, channel[1], &message, MSG_NOSIGNAL);
    syscall(SYS_exit_group, 0);
    __builtin_unreachable();
  }
  if (child < 0)
    error = errno;
  close(channel[1]);
  if (child < 0) {
    close(channel[0]);
    errno = error;
    return -1;
  }
  char control[CMSG_SPACE(sizeof(descriptor))] = {0};
  struct iovec data = {.iov_base = &error, .iov_len = sizeof(error)};
  struct msghdr message = {
      .msg_iov = &data, .msg_iovlen = 1, .msg_control = control, .msg_controllen = sizeof(control)};
  ssize_t count;
  do {
    count = recvmsg(channel[0], &message, MSG_CMSG_CLOEXEC);
  } while (count < 0 && errno == EINTR);
  if (count != sizeof(error) || message.msg_flags & (MSG_TRUNC | MSG_CTRUNC))
    error = EIO;
  struct cmsghdr *header = CMSG_FIRSTHDR(&message);
  if (header && header->cmsg_level == SOL_SOCKET && header->cmsg_type == SCM_RIGHTS &&
      header->cmsg_len == CMSG_LEN(sizeof(descriptor)))
    descriptor = *(int *)CMSG_DATA(header);
  close(channel[0]);
  if (!error && descriptor >= 0 && out_child) {
    *out_child = child;
    return descriptor;
  }
  pid_t reaped;
  do {
    reaped = waitpid(child, &status, 0);
  } while (reaped < 0 && errno == EINTR);
  if (reaped != child || !WIFEXITED(status) || WEXITSTATUS(status) || descriptor < 0)
    error = error ? error : EIO;
  if (error) {
    if (descriptor >= 0)
      close(descriptor);
    errno = error;
    return -1;
  }
  return descriptor;
}

static int readonly_root_direct(void) {
  return readonly_root_direct_ex(NULL);
}

#if !PI_SPEC_AUTHORITY_ONLY
static void close_descriptors_from(int min_fd) {
#ifdef SYS_close_range
  if (syscall(SYS_close_range, (unsigned int)min_fd, ~0U, 0U) == 0)
    return;
#endif
  DIR *dir = opendir("/proc/self/fd");
  if (!dir) {
    for (int fd = min_fd; fd < 1024; fd++)
      close(fd);
    return;
  }
  int dir_fd = dirfd(dir);
  struct dirent *entry;
  while ((entry = readdir(dir)) != NULL) {
    char *end = NULL;
    long fd = strtol(entry->d_name, &end, 10);
    if (!*entry->d_name || *end || fd < min_fd || fd == dir_fd || fd > INT_MAX)
      continue;
    close((int)fd);
  }
  closedir(dir);
}

static int run_readonly_root_helper(pid_t expected_ppid) {
  if (prctl(PR_SET_PDEATHSIG, SIGKILL, 0, 0, 0) < 0 || getppid() != expected_ppid)
    return 70;
  int devnull = open("/dev/null", O_RDWR);
  if (devnull >= 0) {
    for (int fd = 0; fd <= 2; fd++) {
      if (devnull != fd)
        dup2(devnull, fd);
    }
    if (devnull > 2)
      close(devnull);
  }
  close_descriptors_from(4);
  for (;;) {
    char req = 0;
    ssize_t n;
    do {
      n = recv(3, &req, 1, 0);
    } while (n < 0 && errno == EINTR);
    if (n <= 0)
      return 0;
    pid_t child = -1;
    int fd = readonly_root_direct_ex(&child);
    int err = fd >= 0 ? 0 : (errno ? errno : EIO);
    char control[CMSG_SPACE(sizeof(fd))] = {0};
    struct iovec data = {.iov_base = &err, .iov_len = sizeof(err)};
    struct msghdr message = {.msg_iov = &data, .msg_iovlen = 1};
    if (!err && fd >= 0) {
      message.msg_control = control;
      message.msg_controllen = sizeof(control);
      struct cmsghdr *header = CMSG_FIRSTHDR(&message);
      header->cmsg_level = SOL_SOCKET;
      header->cmsg_type = SCM_RIGHTS;
      header->cmsg_len = CMSG_LEN(sizeof(fd));
      *(int *)CMSG_DATA(header) = fd;
    }
    ssize_t sent;
    do {
      sent = sendmsg(3, &message, MSG_NOSIGNAL);
    } while (sent < 0 && errno == EINTR);
    if (fd >= 0)
      close(fd);
    if (child > 0) {
      int status = 0;
      while (waitpid(child, &status, 0) < 0 && errno == EINTR) {}
    }
    if (sent != sizeof(err))
      return 0;
  }
}
#endif

#ifdef __PIC__
static pthread_mutex_t ro_helper_mu = PTHREAD_MUTEX_INITIALIZER;
static int ro_helper_fd = -1;
static pid_t ro_helper_pid = -1;
static pid_t ro_helper_owner_pid = -1;
static uid_t ro_helper_uid = (uid_t)-1;
static gid_t ro_helper_gid = (gid_t)-1;
static dev_t ro_helper_mnt_dev = 0;
static ino_t ro_helper_mnt_ino = 0;
static int ro_helper_disabled = 0;

static int ro_helper_locate(char *buf, size_t size) {
  Dl_info dl;
  if (dladdr((const void *)(uintptr_t)&readonly_root_direct, &dl) && dl.dli_fname) {
    size_t len = strlen(dl.dli_fname);
    if (len > 5 && !strcmp(dl.dli_fname + len - 5, ".node") && len - 5 < size) {
      memcpy(buf, dl.dli_fname, len - 5);
      buf[len - 5] = '\0';
      if (access(buf, X_OK) == 0)
        return 0;
    }
  }
  const char *env_path = getenv("PI_SPEC_HELD_EXEC");
  if (env_path && *env_path && strlen(env_path) < size && access(env_path, X_OK) == 0) {
    strcpy(buf, env_path);
    return 0;
  }
  return -1;
}

static void ro_helper_reset_locked(void) {
  if (ro_helper_fd >= 0) {
    close(ro_helper_fd);
    ro_helper_fd = -1;
  }
  if (ro_helper_pid > 0 && ro_helper_owner_pid == getpid()) {
    int status = 0;
    while (waitpid(ro_helper_pid, &status, 0) < 0 && errno == EINTR) {}
  }
  ro_helper_pid = -1;
  ro_helper_owner_pid = -1;
}

static int ro_helper_ensure_locked(void) {
  struct stat ns;
  if (stat("/proc/self/ns/mnt", &ns) < 0)
    return -1;
  pid_t pid = getpid();
  uid_t uid = getuid();
  gid_t gid = getgid();
  if (ro_helper_fd >= 0 && ro_helper_owner_pid == pid && ro_helper_uid == uid &&
      ro_helper_gid == gid && ro_helper_mnt_dev == ns.st_dev && ro_helper_mnt_ino == ns.st_ino)
    return 0;
  ro_helper_reset_locked();
  char helper_path[PATH_MAX];
  if (ro_helper_locate(helper_path, sizeof(helper_path)) < 0) {
    ro_helper_disabled = 1;
    return -1;
  }
  int pair[2];
  if (socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, pair) < 0)
    return -1;
  int child_sock = pair[1];
  if (child_sock == 3) {
    int moved = fcntl(child_sock, F_DUPFD_CLOEXEC, 4);
    close(child_sock);
    if (moved < 0) {
      close(pair[0]);
      return -1;
    }
    child_sock = moved;
  }
  posix_spawn_file_actions_t fa;
  if (posix_spawn_file_actions_init(&fa) != 0) {
    close(pair[0]);
    close(child_sock);
    return -1;
  }
  if (posix_spawn_file_actions_adddup2(&fa, child_sock, 3) != 0) {
    posix_spawn_file_actions_destroy(&fa);
    close(pair[0]);
    close(child_sock);
    return -1;
  }
  char ppid_buf[32];
  snprintf(ppid_buf, sizeof(ppid_buf), "%d", (int)pid);
  char *argv[] = {helper_path, (char *)"--readonly-root-helper", ppid_buf, NULL};
  pid_t hpid = -1;
  int rc = posix_spawn(&hpid, helper_path, &fa, NULL, argv, environ);
  posix_spawn_file_actions_destroy(&fa);
  close(child_sock);
  if (rc != 0 || hpid <= 0) {
    close(pair[0]);
    return -1;
  }
  ro_helper_fd = pair[0];
  ro_helper_pid = hpid;
  ro_helper_owner_pid = pid;
  ro_helper_uid = uid;
  ro_helper_gid = gid;
  ro_helper_mnt_dev = ns.st_dev;
  ro_helper_mnt_ino = ns.st_ino;
  return 0;
}

static int readonly_root(void) {
  pthread_mutex_lock(&ro_helper_mu);
  if (!ro_helper_disabled) {
    for (int attempt = 0; attempt < 2; attempt++) {
      if (ro_helper_ensure_locked() < 0)
        break;
      char req = 1;
      ssize_t sent;
      do {
        sent = send(ro_helper_fd, &req, 1, MSG_NOSIGNAL);
      } while (sent < 0 && errno == EINTR);
      if (sent != 1) {
        ro_helper_reset_locked();
        continue;
      }
      int err = EIO;
      int descriptor = -1;
      char control[CMSG_SPACE(sizeof(descriptor))] = {0};
      struct iovec data = {.iov_base = &err, .iov_len = sizeof(err)};
      struct msghdr message = {.msg_iov = &data,
                               .msg_iovlen = 1,
                               .msg_control = control,
                               .msg_controllen = sizeof(control)};
      ssize_t count;
      do {
        count = recvmsg(ro_helper_fd, &message, MSG_CMSG_CLOEXEC);
      } while (count < 0 && errno == EINTR);
      if (count != sizeof(err) || (message.msg_flags & (MSG_TRUNC | MSG_CTRUNC))) {
        ro_helper_reset_locked();
        continue;
      }
      struct cmsghdr *header = CMSG_FIRSTHDR(&message);
      if (header && header->cmsg_level == SOL_SOCKET && header->cmsg_type == SCM_RIGHTS &&
          header->cmsg_len == CMSG_LEN(sizeof(descriptor)))
        descriptor = *(int *)CMSG_DATA(header);
      pthread_mutex_unlock(&ro_helper_mu);
      if (!err && descriptor >= 0)
        return descriptor;
      if (descriptor >= 0)
        close(descriptor);
      errno = err ? err : EIO;
      return -1;
    }
  }
  pthread_mutex_unlock(&ro_helper_mu);
  return readonly_root_direct();
}
#else
static int readonly_root(void) {
  return readonly_root_direct();
}
#endif

/* openat2(RESOLVE_IN_ROOT) returns EAGAIN when a '..' component races with a
 * concurrent rename or mount transition (man 2 openat2). */
static int openat2_retry(int dirfd, const char *pathname, const struct open_how *how) {
  for (int attempt = 0; attempt < PI_DOMAIN_UPDATE_ATTEMPTS; attempt++) {
    int fd = (int)syscall(SYS_openat2, dirfd, pathname, how, sizeof(*how));
    if (fd >= 0 || (errno != EINTR && errno != EAGAIN))
      return fd;
  }
  errno = EAGAIN;
  return -1;
}

/* Open a gate (0), bind its observer PID (>0), or release the parent ends (-1).
 * Thread-local state cannot lend one worker's launch to another callback. */
static const struct open_how ROOT_BOUND_DIR_HOW = {
    .flags = O_PATH | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC,
    .resolve = RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS,
};

static int open_root_bound_parent(int32_t root_fd, const char *rel_parent, uint32_t rel_len,
                                  const char *base, uint32_t base_len, int *parent_fd_out) {
  if (!base_len || rel_parent[rel_len] != '\0' || base[base_len] != '\0' ||
      strnlen(rel_parent, rel_len) != rel_len || strnlen(base, base_len) != base_len ||
      memchr(base, '/', base_len) != NULL ||
      (base_len == 1 && base[0] == '.') || (base_len == 2 && base[0] == '.' && base[1] == '.'))
    return -2;
  if (root_fd < 0) { errno = EBADF; return -1; }
  int fd = rel_len > 0 ? openat2_retry(root_fd, rel_parent, &ROOT_BOUND_DIR_HOW) : root_fd;
  if (fd < 0) return -1;
  *parent_fd_out = fd;
  return 0;
}

static ssize_t readlink_proc_fd(int fd, char *path_ptr, size_t max_len) {
  char proc_fd[64];
  snprintf(proc_fd, sizeof(proc_fd), "/proc/self/fd/%d", fd);
  return readlink(proc_fd, path_ptr, max_len);
}

static int valid_in_root_path(const char *path_ptr, uint32_t path_len, size_t length) {
  return path_len > 0 && 128 + (size_t)path_len + 1 <= length &&
         path_ptr[path_len] == '\0' && memchr(path_ptr, '\0', path_len) == NULL;
}

enum { PI_CREATE_OUTPUT_PIPE = -25 };
static napi_value startup_bridge(napi_env env, napi_callback_info info) {
  size_t count = 3;
  napi_value arguments[3];
  napi_value result;
  int32_t operation;
  int32_t value = -1;
  if (napi_get_cb_info(env, info, &count, arguments, NULL, NULL) || !count ||
      napi_get_value_int32(env, arguments[0], &operation))
    return NULL;
  if (count >= 2) {
    void *bytes;
    size_t length;
    if (napi_get_buffer_info(env, arguments[1], &bytes, &length) || length > PI_HELD_BRIDGE_BYTES)
      return NULL;
    if (operation == -3) {
      /* Two little-endian int64 values followed by one terminated path; keep
       * its access time.
       */
      uint64_t fields[2];
      if (length < sizeof(fields) + 2 ||
          strnlen((char *)bytes + sizeof(fields), length - sizeof(fields)) !=
              length - sizeof(fields) - 1)
        return NULL;
      memcpy(fields, bytes, sizeof(fields));
      struct timespec times[2] = {
          {.tv_nsec = UTIME_OMIT},
          {.tv_sec = (int64_t)le64toh(fields[0]), .tv_nsec = (int64_t)le64toh(fields[1])}};
      if (times[1].tv_nsec < 0 || times[1].tv_nsec > 999999999)
        return NULL;
      value = utimensat(AT_FDCWD, (char *)bytes + sizeof(fields), times, AT_SYMLINK_NOFOLLOW);
      if (value < 0 && errno == ENOENT)
        value = 0;
    } else if (operation == -5) {
      if (length)
        return NULL;
      value = readonly_root();
    } else if (operation == -6) {
      /* Root fd and open flags, followed by one terminated absolute path. */
      uint32_t fields[2];
      if (length < 10 || strnlen((char *)bytes + 8, length - 8) != length - 9)
        return NULL;
      memcpy(fields, bytes, sizeof(fields));
      if (le32toh(fields[1]) &
          ~(O_PATH | O_NOFOLLOW | O_DIRECTORY | O_NONBLOCK | O_NOATIME | O_CLOEXEC)) {
        errno = EINVAL;
        value = -1;
      } else {
        struct open_how how = {.flags = le32toh(fields[1]) | O_CLOEXEC,
                               .resolve = RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS};
        value = openat2_retry((int32_t)le32toh(fields[0]), (char *)bytes + 8, &how);
      }
    } else if (operation == -13) {
      if (length)
        return NULL;
      value = memfd_create("pi-artifact", MFD_CLOEXEC | MFD_ALLOW_SEALING);
    } else if (operation == -14) {
      int32_t fields[2];
      if (length != sizeof(fields))
        return NULL;
      memcpy(fields, bytes, sizeof(fields));
      int fd = (int32_t)le32toh(fields[0]);
      int seals = F_SEAL_WRITE | F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL;
      value = fields[1] ? fcntl(fd, F_ADD_SEALS, seals) : fcntl(fd, F_GET_SEALS);
      if (value >= 0)
        value = fields[1] || (value & seals) == seals;
    } else if (operation == -16) {
      if (length != sizeof(struct utsname))
        return NULL;
      value = uname(bytes);
    } else if (operation == -17) {
      int32_t pid_arg;
      if (length != 2064)
        return NULL;
      memcpy(&pid_arg, bytes, sizeof(pid_arg));
      pid_t target = (pid_t)le32toh((uint32_t)pid_arg);
      struct sched_param param = {0};
      int policy = (int)syscall(SYS_sched_getscheduler, target);
      errno = 0;
      int nice_val = getpriority(PRIO_PROCESS, (id_t)target);
      int nice_err = errno;
      unsigned char mask[2048] = {0};
      long mask_len = syscall(SYS_sched_getaffinity, target, sizeof(mask), mask);
      if (policy < 0 || nice_err || mask_len <= 0 || mask_len > (long)sizeof(mask) ||
          syscall(SYS_sched_getparam, target, &param) < 0)
        value = -1;
      else {
        int32_t header[4] = {
            (int32_t)htole32((uint32_t)policy),
            (int32_t)htole32((uint32_t)param.sched_priority),
            (int32_t)htole32((uint32_t)nice_val),
            (int32_t)htole32((uint32_t)mask_len),
        };
        memcpy(bytes, header, sizeof(header));
        memcpy((unsigned char *)bytes + sizeof(header), mask, (size_t)mask_len);
        value = 0;
      }
    } else if (operation == -18) {
      uint32_t header[4];
      if (length < 4300)
        return NULL;
      memcpy(header, bytes, sizeof(header));
      int32_t root_fd = (int32_t)le32toh(header[0]);
      uint32_t open_flags = le32toh(header[1]);
      uint32_t need_stat = le32toh(header[2]);
      uint32_t path_len = le32toh(header[3]);
      char *path_ptr = (char *)bytes + 128;
      if (!valid_in_root_path(path_ptr, path_len, length))
        return NULL;
      if (open_flags & ~(O_PATH | O_NOFOLLOW | O_CLOEXEC)) {
        errno = EINVAL;
        value = -1;
      } else {
        struct open_how how = {.flags = open_flags | O_CLOEXEC,
                               .resolve = RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS};
        int fd = openat2_retry(root_fd, path_ptr, &how);
        if (fd < 0)
          value = -1;
        else {
          ssize_t rlen = readlink_proc_fd(fd, path_ptr, length - 128);
          int err = 0;
          struct statx stx;
          if (rlen < 0)
            err = errno ? errno : EIO;
          else if ((size_t)rlen >= length - 128)
            err = ENAMETOOLONG;
          else if (need_stat) {
            memset(&stx, 0, sizeof(stx));
            if (statx(fd, "", AT_EMPTY_PATH | AT_STATX_SYNC_AS_STAT,
                      STATX_BASIC_STATS | STATX_BTIME, &stx) < 0)
              err = errno ? errno : EIO;
          }
          close(fd);
          if (err) {
            errno = err;
            value = -1;
          } else {
            if (need_stat) {
              uint64_t ufields[10] = {
                  htole64((uint64_t)makedev(stx.stx_dev_major, stx.stx_dev_minor)),
                  htole64((uint64_t)stx.stx_ino),
                  htole64((uint64_t)stx.stx_mode),
                  htole64((uint64_t)stx.stx_nlink),
                  htole64((uint64_t)stx.stx_uid),
                  htole64((uint64_t)stx.stx_gid),
                  htole64((uint64_t)makedev(stx.stx_rdev_major, stx.stx_rdev_minor)),
                  htole64((uint64_t)stx.stx_size),
                  htole64((uint64_t)stx.stx_blksize),
                  htole64((uint64_t)stx.stx_blocks),
              };
              int64_t btime_sec =
                  (stx.stx_mask & STATX_BTIME) ? (int64_t)stx.stx_btime.tv_sec : 0LL;
              uint32_t btime_nsec =
                  (stx.stx_mask & STATX_BTIME) ? (uint32_t)stx.stx_btime.tv_nsec : 0U;
              uint64_t sec_fields[4] = {
                  htole64((uint64_t)(int64_t)stx.stx_atime.tv_sec),
                  htole64((uint64_t)(int64_t)stx.stx_mtime.tv_sec),
                  htole64((uint64_t)(int64_t)stx.stx_ctime.tv_sec),
                  htole64((uint64_t)btime_sec),
              };
              uint32_t nsec_fields[4] = {
                  htole32((uint32_t)stx.stx_atime.tv_nsec),
                  htole32((uint32_t)stx.stx_mtime.tv_nsec),
                  htole32((uint32_t)stx.stx_ctime.tv_nsec),
                  htole32(btime_nsec),
              };
              memcpy(bytes, ufields, sizeof(ufields));
              memcpy((unsigned char *)bytes + 80, sec_fields, sizeof(sec_fields));
              memcpy((unsigned char *)bytes + 112, nsec_fields, sizeof(nsec_fields));
            }
            value = (int32_t)rlen;
          }
        }
      }
    } else if (operation == -19) {
      uint32_t header[2];
      if (length < 8192)
        return NULL;
      memcpy(header, bytes, sizeof(header));
      int32_t root_fd = (int32_t)le32toh(header[0]);
      uint32_t path_len = le32toh(header[1]);
      char *path_ptr = (char *)bytes + 128;
      if (!valid_in_root_path(path_ptr, path_len, length))
        return NULL;
      struct open_how how = {.flags = O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOATIME,
                             .resolve = RESOLVE_IN_ROOT | RESOLVE_NO_MAGICLINKS};
      int fd = openat2_retry(root_fd, path_ptr, &how);
      if (fd < 0 && errno == EPERM) {
        how.flags = O_RDONLY | O_DIRECTORY | O_CLOEXEC;
        fd = openat2_retry(root_fd, path_ptr, &how);
      }
      if (fd < 0)
        value = -1;
      else {
        ssize_t rlen = readlink_proc_fd(fd, path_ptr, length - 128);
        if (rlen < 0 || (size_t)rlen >= length - 512) {
          int err = rlen < 0 ? (errno ? errno : EIO) : ENAMETOOLONG;
          close(fd);
          errno = err;
          value = -1;
        } else {
          size_t start = (128 + (size_t)rlen + 7) & ~(size_t)7;
          size_t used = start;
          int err = 0;
          int complete = 0;
          while (length - used >= 280) {
            long n = syscall(SYS_getdents64, fd, (unsigned char *)bytes + used, length - used);
            if (n < 0) {
              if (errno != EINVAL)
                err = errno ? errno : EIO;
              break;
            }
            if (n == 0) {
              complete = 1;
              break;
            }
            used += (size_t)n;
          }
          close(fd);
          if (err) {
            errno = err;
            value = -1;
          } else if (complete) {
            uint32_t out_header[3] = {
                htole32((uint32_t)rlen),
                htole32((uint32_t)start),
                htole32((uint32_t)(used - start)),
            };
            memcpy(bytes, out_header, sizeof(out_header));
            value = 1;
          } else {
            value = 0;
          }
        }
      }
    } else if (operation == -20) {
      uint32_t fields[2];
      if (length != 16)
        return NULL;
      memcpy(fields, bytes, sizeof(fields));
      int32_t target_fd = (int32_t)le32toh(fields[0]);
      uint32_t mode = le32toh(fields[1]);
      if (mode == 0 || mode == 2) {
        if (mode == 0) {
          struct statfs sfs;
          if (fstatfs(target_fd, &sfs) < 0) {
            value = -1;
            goto op20_done;
          }
          if (sfs.f_type != EXT4_SUPER_MAGIC && sfs.f_type != XFS_SUPER_MAGIC &&
              sfs.f_type != BTRFS_SUPER_MAGIC && sfs.f_type != F2FS_SUPER_MAGIC) {
            value = 0;
            goto op20_done;
          }
        }
#ifdef STATX_MNT_ID
        struct statx stx;
        if (statx(target_fd, "", AT_EMPTY_PATH | AT_STATX_SYNC_AS_STAT, STATX_MNT_ID, &stx) < 0) {
          value = (errno == ENOSYS) ? 0 : -1;
        } else if (!(stx.stx_mask & STATX_MNT_ID)) {
          value = 0;
        } else {
          uint64_t mnt_id = htole64((uint64_t)stx.stx_mnt_id);
          memcpy((char *)bytes + 8, &mnt_id, sizeof(mnt_id));
          value = 1;
        }
#else
        value = 0;
#endif
      } else if (mode == 1) {
        value = syncfs(target_fd);
      } else {
        errno = EINVAL;
        value = -1;
      }
op20_done:;
    } else if (operation == -22) {
      /* Root-bound atomic publish: verify both source (op=0,1) and destination ancestors beneath
       * root_fd with openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS) and bind renameat2 /
       * mkdirat+fchmod / symlinkat directly to verified directory descriptors. */
      uint32_t hdr[6];
      if (length < 27)
        return NULL;
      memcpy(hdr, bytes, sizeof(hdr));
      int32_t root_fd = (int32_t)le32toh(hdr[0]);
      uint32_t op = le32toh(hdr[1]);
      uint32_t mode = le32toh(hdr[2]);
      uint32_t rel_len = le32toh(hdr[3]);
      uint32_t base_len = le32toh(hdr[4]);
      uint32_t src_len = le32toh(hdr[5]);
      size_t need = 24 + (size_t)rel_len + 1 + (size_t)base_len + 1 + (size_t)src_len + 1;
      if (base_len == 0 || need > length)
        return NULL;
      const char *rel_parent = (const char *)bytes + 24;
      const char *base = rel_parent + rel_len + 1;
      const char *src = base + base_len + 1;
      if (src[src_len] != '\0' || strnlen(src, src_len) != src_len)
        return NULL;
      uint32_t out_flags = 0;
      memcpy(bytes, &out_flags, sizeof(out_flags));
      int parent_fd = -1;
      int p_rc = open_root_bound_parent(root_fd, rel_parent, rel_len, base, base_len, &parent_fd);
      if (p_rc == -2)
        return NULL;
      if (p_rc < 0) {
        value = -1;
      } else {
        out_flags = htole32(2U);
        memcpy(bytes, &out_flags, sizeof(out_flags));
        int err = 0;
        if (op == 0 || op == 1 || op == 6) {
          if (src_len == 0 || src[0] == '/') {
            err = EINVAL;
          } else {
            const char *src_slash = memrchr(src, '/', src_len);
            const char *src_base = src_slash ? src_slash + 1 : src;
            size_t src_base_len = src_slash ? (size_t)(src + src_len - src_base) : src_len;
            int src_parent_fd = root_fd;
            int close_src_parent = 0;
            if (src_base_len == 0 || (src_base_len == 1 && src_base[0] == '.') ||
                (src_base_len == 2 && src_base[0] == '.' && src_base[1] == '.')) {
              err = EINVAL;
            } else if (src_slash) {
              size_t src_dir_len = (size_t)(src_slash - src);
              if (src_dir_len == 0 || src_dir_len >= PATH_MAX) {
                err = EINVAL;
              } else {
                char src_dir[PATH_MAX];
                memcpy(src_dir, src, src_dir_len);
                src_dir[src_dir_len] = '\0';
                src_parent_fd = openat2_retry(root_fd, src_dir, &ROOT_BOUND_DIR_HOW);
                if (src_parent_fd < 0)
                  err = errno ? errno : EIO;
                else
                  close_src_parent = 1;
              }
            }
            if (!err && op == 1) {
              struct stat st;
              if (fstatat(parent_fd, base, &st, AT_SYMLINK_NOFOLLOW) == 0) {
                if (S_ISLNK(st.st_mode))
                  err = ELOOP;
                else if (!S_ISREG(st.st_mode))
                  err = EINVAL;
              } else if (errno != ENOENT) {
                err = errno ? errno : EIO;
              }
            }
            if (!err) {
              if (op == 0) {
#ifdef RENAME_NOREPLACE
                if (renameat2(src_parent_fd, src_base, parent_fd, base, RENAME_NOREPLACE) < 0)
                  err = errno ? errno : EIO;
#else
                err = ENOSYS;
#endif
              } else if (op == 1) {
                if (renameat2(src_parent_fd, src_base, parent_fd, base, 0) < 0)
                  err = errno ? errno : EIO;
              } else {
                if (linkat(src_parent_fd, src_base, parent_fd, base, 0) < 0)
                  err = errno ? errno : EIO;
              }
            }
            if (close_src_parent)
              close(src_parent_fd);
          }
        } else if (op == 2) {
          mode_t perm = (mode_t)(mode & 0777U);
          if (mkdirat(parent_fd, base, perm) < 0) {
            err = errno ? errno : EIO;
          } else {
            out_flags = htole32(3U);
            memcpy(bytes, &out_flags, sizeof(out_flags));
            if (mode & 0x10000U) {
              int dfd = openat(parent_fd, base, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
              if (dfd < 0) {
                err = errno ? errno : EIO;
              } else {
                if (fchmod(dfd, perm) < 0)
                  err = errno ? errno : EIO;
                close(dfd);
              }
            }
          }
        } else if (op == 3) {
          if (src_len == 0) {
            err = EINVAL;
          } else if (symlinkat(src, parent_fd, base) < 0) {
            err = errno ? errno : EIO;
          }
        } else if (op == 4) {
          if (mode & 1U) {
            struct stat st;
            if (fstatat(parent_fd, base, &st, AT_SYMLINK_NOFOLLOW) == 0) {
              if (S_ISLNK(st.st_mode))
                err = ELOOP;
              else if (!S_ISREG(st.st_mode))
                err = S_ISDIR(st.st_mode) ? EISDIR : EINVAL;
            } else if (errno != ENOENT) {
              err = errno ? errno : EIO;
            }
          }
          if (!err && unlinkat(parent_fd, base, 0) < 0)
            err = errno ? errno : EIO;
        } else if (op == 5) {
          if (unlinkat(parent_fd, base, AT_REMOVEDIR) < 0)
            err = errno ? errno : EIO;
        } else {
          err = EINVAL;
        }
        if (rel_len > 0)
          close(parent_fd);
        if (err) {
          errno = err;
          value = -1;
        } else {
          value = 0;
        }
      }
    } else if (operation == -23) {
      /* Root-bound exclusive staging open: resolve parent strictly beneath root_fd and
       * openat(O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC), yielding fd to callback. */
      uint32_t hdr[4];
      if (length < 18)
        return NULL;
      memcpy(hdr, bytes, sizeof(hdr));
      int32_t root_fd = (int32_t)le32toh(hdr[0]);
      uint32_t mode = le32toh(hdr[1]);
      uint32_t rel_len = le32toh(hdr[2]);
      uint32_t base_len = le32toh(hdr[3]);
      size_t need = 16 + (size_t)rel_len + 1 + (size_t)base_len + 1;
      if (base_len == 0 || need > length)
        return NULL;
      const char *rel_parent = (const char *)bytes + 16;
      const char *base = rel_parent + rel_len + 1;
      int parent_fd = -1;
      int p_rc = open_root_bound_parent(root_fd, rel_parent, rel_len, base, base_len, &parent_fd);
      if (p_rc == -2)
        return NULL;
      if (p_rc < 0) {
        value = -1;
      } else {
        int sfd = openat(parent_fd, base, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC,
                         (mode_t)(mode & 0777U));
        int err = sfd < 0 ? (errno ? errno : EIO) : 0;
        if (rel_len > 0)
          close(parent_fd);
        if (sfd < 0) {
          errno = err;
          value = -1;
        } else {
          value = sfd;
        }
      }
    } else if (operation == PI_CREATE_OUTPUT_PIPE) {
      int fds[2];
      if (length != sizeof(fds))
        return NULL;
      value = pipe2(fds, O_CLOEXEC);
      if (!value)
        memcpy(bytes, fds, sizeof(fds));
    } else if (operation == -24) {
      /* Set mtime on an open fd via futimens, keeping atime untouched (UTIME_OMIT). */
      if (length != 24)
        return NULL;
      uint32_t fd_hdr[2];
      uint64_t fields[2];
      memcpy(fd_hdr, bytes, sizeof(fd_hdr));
      memcpy(fields, (const char *)bytes + 8, sizeof(fields));
      int32_t target_fd = (int32_t)le32toh(fd_hdr[0]);
      struct timespec times[2] = {
          {.tv_nsec = UTIME_OMIT},
          {.tv_sec = (int64_t)le64toh(fields[0]), .tv_nsec = (int64_t)le64toh(fields[1])}};
      if (times[1].tv_nsec < 0 || times[1].tv_nsec > 999999999)
        return NULL;
      value = futimens(target_fd, times);
    } else if (operation == -15) {
      if (length <= sizeof(struct pi_domain_packet) ||
          strnlen((char *)bytes + sizeof(struct pi_domain_packet),
                  length - sizeof(struct pi_domain_packet)) !=
              length - sizeof(struct pi_domain_packet) - 1)
        return NULL;
      struct pi_domain_packet packet;
      memcpy(&packet, bytes, sizeof(packet));
      value = pi_domain_exchange((char *)bytes + sizeof(packet), &packet);
      if (!value)
        memcpy(bytes, &packet, sizeof(packet));
    } else if (operation == -7) {
      uint32_t fd;
      if (length < 5)
        return NULL;
      memcpy(&fd, bytes, sizeof(fd));
      struct stat entry;
      if (fstat((int32_t)le32toh(fd), &entry))
        value = -1;
      else if (!S_ISLNK(entry.st_mode)) {
        errno = EINVAL;
        value = -1;
      } else
        value = syscall(SYS_readlinkat, (int32_t)le32toh(fd), "", (char *)bytes + 4, length - 4);

    } else {
      if (length < 24)
        return NULL;
      value = syscall(SYS_getdents64, operation, bytes, length);
    }
    if (value >= 0 && (operation == -5 || operation == -6 || operation == -13 || operation == -23)) {
      /* Native ownership never crosses this synchronous call. Node tracks the
       * adopted duplicate even if its worker terminates while the JavaScript
       * callback runs. */
      napi_value fd;
      napi_value receiver;
      int failed = count != 3 || napi_create_int32(env, value, &fd) ||
                   napi_get_undefined(env, &receiver) ||
                   napi_call_function(env, receiver, arguments[2], 1, &fd, &result);
      int close_rc = close(value);
      if (operation == -23 && !failed && close_rc < 0) {
        int err = errno ? errno : EIO;
        return napi_create_int32(env, -err, &result) ? NULL : result;
      }
      return failed ? NULL : result;
    }
    if (value < 0)
      value = -errno;
  } else if (!operation && startup_gate[0] < 0) {
    if (!socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, startup_gate))
      value = startup_gate[1];
  } else if (operation > 0 && startup_gate[0] >= 0 && !startup_observer) {
    startup_observer = operation;
    close(startup_gate[1]);
    startup_gate[1] = -1;
    value = 0;
  } else if (operation == -2 && startup_gate[0] < 0) {
    value = prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0);
  } else if (operation == -1) {
    close(startup_gate[0]);
    close(startup_gate[1]);
    startup_gate[0] = startup_gate[1] = -1;
    startup_observer = 0;
    value = 0;
  }
  return napi_create_int32(env, value, &result) ? NULL : result;
}

napi_value napi_register_module_v1(napi_env env, napi_value exports) {
  (void)exports;
  napi_value result;
  if (!napi_create_function || !napi_get_cb_info || !napi_get_value_int32 || !napi_create_int32 ||
      !napi_get_buffer_info || !napi_get_undefined || !napi_call_function ||
      pthread_once(&startup_registration, register_startup) || !startup_registered)
    return NULL;
  return napi_create_function(env, "startup", (size_t)-1, startup_bridge, NULL, &result) ? NULL
                                                                                         : result;
}

enum {
  TRACER_CMD_RELEASE_BARRIER = 256,
  TRACER_CMD_ACQUIRE_BARRIER = 257,
  TRACER_CMD_SIGNAL_BASE = 512,
  TRACER_CMD_ARM_AND_RELEASE_BASE = 768,
};

struct output_event {
  unsigned fd;
  size_t length;
  unsigned char *data;
};

struct decision_job {
  pthread_t thread;
  pid_t pid;
  const char *socket_path;
  const char *token;
  const char *execution_id;
  int channel[2];
  int connection;
  int outputs[3];
  int result;
  int pidfd;
  struct output_event *events;
  unsigned count;
  int release_barrier;
  int probe;
  int has_output_flags;
  unsigned output_flags[2];
};

struct traced_process {
  pid_t pid;
  int fd;
  int armed;
  enum { TRACE_RUNNING, TRACE_STOPPED, TRACE_GROUP_STOP } stop;
  int pending;
  int awaiting_barrier;
  int delivered;
  int historical;
  int awaiting_parent;
  int vforking;
  struct decision_job *job;
  struct traced_process *next;
};

static int replace_with_exit(pid_t pid, unsigned code) {
#if defined(__x86_64__)
  struct user_regs_struct registers;
  if (ptrace(PTRACE_GETREGS, pid, 0, &registers) < 0)
    return -1;
  unsigned char stub[16] = {
      0xbf, code, code >> 8, code >> 16, code >> 24, 0xb8, 0xe7, 0, 0, 0, 0x0f, 0x05,
  };
  for (size_t offset = 0; offset < sizeof(stub); offset += sizeof(long)) {
    long word;
    memcpy(&word, stub + offset, sizeof(word));
    if (ptrace(PTRACE_POKETEXT, pid, registers.rip + offset, word) < 0)
      return -1;
  }
  return 0;
#else
  (void)pid;
  (void)code;
  errno = ENOTSUP;
  return -1;
#endif
}

static int transfer(int fd, void *buffer, size_t length, int writing) {
  unsigned char *cursor = buffer;
  while (length) {
    ssize_t moved = writing ? write(fd, cursor, length) : read(fd, cursor, length);
    if (moved < 0 && errno == EINTR)
      continue;
    if (moved <= 0)
      return -1;
    cursor += moved;
    length -= (size_t)moved;
  }
  return 0;
}

static int read_line(int fd, char *buffer, size_t capacity) {
  size_t length = 0;
  while (length + 1 < capacity) {
    char byte;
    if (transfer(fd, &byte, 1, 0) < 0)
      return -1;
    if (byte == '\n') {
      buffer[length] = 0;
      return 0;
    }
    buffer[length++] = byte;
  }
  errno = EMSGSIZE;
  return -1;
}

static FILE *process_file(pid_t pid, const char *name) {
  char path[64];
  snprintf(path, sizeof(path), "/proc/%d/%s", pid, name);
  return fopen(path, "re");
}

/* Check /proc/<pid>/fd; when check_stdio is set, also mirror checkReplayableDescriptors() and detect regular stdio. */
static int scan_descriptors(pid_t pid, int check_stdio, int *regular_stdio) {
  if (regular_stdio)
    *regular_stdio = 0;
  char path[64];
  snprintf(path, sizeof(path), "/proc/%ld/fd", (long)pid);
  DIR *directory = opendir(path);
  if (!directory)
    return -1;
  int seen0 = 0, seen1 = 0, seen2 = 0, unmodeled = 0;
  int scanner = pid == getpid() ? dirfd(directory) : -1;
  for (;;) {
    errno = 0;
    struct dirent *entry = readdir(directory);
    if (!entry) {
      if (errno)
        unmodeled = -1;
      break;
    }
    if (entry->d_name[0] == '.')
      continue;
    char *end;
    long fd = strtol(entry->d_name, &end, 10);
    if (*end || fd < 0 || fd > INT_MAX) {
      if (check_stdio) {
        unmodeled = 1;
        break;
      }
      continue;
    }
    if (fd == scanner)
      continue;
    if (fd >= 3) {
      if (!check_stdio) {
        unmodeled = 1;
        break;
      }
      continue;
    }
    if (fd == 0)
      seen0 = 1;
    else if (fd == 1)
      seen1 = 1;
    else if (fd == 2)
      seen2 = 1;
  }
  closedir(directory);
  if (!check_stdio)
    return unmodeled;
  if (unmodeled != 0 || !seen1 || !seen2)
    return unmodeled < 0 ? -1 : 1;
  for (int fd = 0; fd <= 2; fd++) {
    if (fd == 0 && !seen0)
      continue;
    snprintf(path, sizeof(path), "/proc/%ld/fd/%d", (long)pid, fd);
    struct stat st;
    if (stat(path, &st) < 0)
      return -1;
    mode_t kind = st.st_mode & S_IFMT;
    if (fd == 0) {
      if (kind != S_IFCHR && kind != S_IFIFO && kind != S_IFSOCK)
        return 1;
      continue;
    }
    if (kind == S_IFREG) {
      if (regular_stdio)
        *regular_stdio = 1;
      continue;
    }
    if (kind == S_IFIFO || kind == S_IFSOCK)
      continue;
    if (kind == S_IFCHR) {
      char target[32];
      ssize_t len = readlink(path, target, sizeof(target) - 1);
      if (len == 9 && !memcmp(target, "/dev/null", 9))
        continue;
    }
    return 1;
  }
  return 0;
}

/* Read credentials only for the held child of this observer. */

struct process_credentials {
  unsigned parent;
  unsigned uid[4];
  unsigned gid[4];
  unsigned no_new_privileges;
  unsigned threads;
  unsigned seccomp;
  unsigned long long permitted;
  unsigned long long effective;
  unsigned long long inheritable;
  unsigned long long ambient;
  unsigned long long pending;
  unsigned long long shared_pending;
};

static int parse_u32_field(const char *p, unsigned *out) {
  while (*p == ' ' || *p == '\t') p++;
  if (*p < '0' || *p > '9') return 0;
  unsigned long v = 0;
  while (*p >= '0' && *p <= '9') { v = v * 10ul + (unsigned long)(*p++ - '0'); }
  *out = (unsigned)v;
  return 1;
}

static int parse_u32_quad(const char *p, unsigned out[4]) {
  for (unsigned i = 0; i < 4; i++) {
    while (*p == ' ' || *p == '\t') p++;
    if (*p < '0' || *p > '9') return 0;
    unsigned long v = 0;
    while (*p >= '0' && *p <= '9') { v = v * 10ul + (unsigned long)(*p++ - '0'); }
    out[i] = (unsigned)v;
  }
  return 1;
}

static int parse_hex64_field(const char *p, unsigned long long *out) {
  while (*p == ' ' || *p == '\t') p++;
  char *end = NULL;
  unsigned long long v = strtoull(p, &end, 16);
  if (end == p) return 0;
  *out = v;
  return 1;
}

static int process_credentials(pid_t pid, struct process_credentials *value) {
  char path[64];
  snprintf(path, sizeof(path), "/proc/%d/status", pid);
  int fd = open(path, O_RDONLY | O_CLOEXEC);
  if (fd < 0)
    return -1;
  char buf[4096];
  size_t len = 0;
  for (;;) {
    ssize_t n = read(fd, buf + len, sizeof(buf) - 1 - len);
    if (n < 0) {
      if (errno == EINTR) continue;
      close(fd);
      return -1;
    }
    if (n == 0) break;
    len += (size_t)n;
    if (len >= sizeof(buf) - 1) break;
  }
  close(fd);
  buf[len] = '\0';
  unsigned fields = 0;
  for (const char *line = buf; *line; ) {
    const char *nl = strchr(line, '\n');
    size_t llen = nl ? (size_t)(nl - line) : strlen(line);
    if (llen > 5 && !memcmp(line, "PPid:", 5)) fields |= parse_u32_field(line + 5, &value->parent) ? 1u : 0u;
    else if (llen > 4 && !memcmp(line, "Uid:", 4)) fields |= parse_u32_quad(line + 4, value->uid) ? 2u : 0u;
    else if (llen > 4 && !memcmp(line, "Gid:", 4)) fields |= parse_u32_quad(line + 4, value->gid) ? 4u : 0u;
    else if (llen > 7 && !memcmp(line, "CapPrm:", 7)) fields |= parse_hex64_field(line + 7, &value->permitted) ? 8u : 0u;
    else if (llen > 7 && !memcmp(line, "CapEff:", 7)) fields |= parse_hex64_field(line + 7, &value->effective) ? 16u : 0u;
    else if (llen > 7 && !memcmp(line, "CapInh:", 7)) fields |= parse_hex64_field(line + 7, &value->inheritable) ? 32u : 0u;
    else if (llen > 7 && !memcmp(line, "CapAmb:", 7)) fields |= parse_hex64_field(line + 7, &value->ambient) ? 64u : 0u;
    else if (llen > 11 && !memcmp(line, "NoNewPrivs:", 11)) fields |= parse_u32_field(line + 11, &value->no_new_privileges) ? 128u : 0u;
    else if (llen > 8 && !memcmp(line, "Threads:", 8)) fields |= parse_u32_field(line + 8, &value->threads) ? 256u : 0u;
    else if (llen > 8 && !memcmp(line, "Seccomp:", 8)) fields |= parse_u32_field(line + 8, &value->seccomp) ? 512u : 0u;
    else if (llen > 7 && !memcmp(line, "SigPnd:", 7)) fields |= parse_hex64_field(line + 7, &value->pending) ? 1024u : 0u;
    else if (llen > 7 && !memcmp(line, "ShdPnd:", 7)) fields |= parse_hex64_field(line + 7, &value->shared_pending) ? 2048u : 0u;
    line = nl ? nl + 1 : line + llen;
  }
  return fields == 4095u ? 0 : -1;
}

static int duplicate_tracee_fd(struct decision_job *job, unsigned fd) {
#if defined(SYS_pidfd_open) && defined(SYS_pidfd_getfd)
  if (job->pidfd < 0)
    job->pidfd = (int)syscall(SYS_pidfd_open, job->pid, 0);
  if (job->pidfd < 0) {
    char line[256];
    int group = job->pid;
    FILE *status = process_file(job->pid, "status");
    if (status) {
      while (fgets(line, sizeof(line), status))
        if (sscanf(line, "Tgid: %d", &group) == 1)
          break;
      fclose(status);
    }
    if (group != job->pid && syscall(SYS_kcmp, job->pid, group, KCMP_FILES, 0, 0) == 0)
      job->pidfd = (int)syscall(SYS_pidfd_open, group, 0);
  }

  /* Both syscalls return CLOEXEC handles; one process pin serves the entire
   * held decision. */
  if (job->pidfd >= 0)
    return (int)syscall(SYS_pidfd_getfd, job->pidfd, fd, 0);
#endif
  return -1;
}

static int has_unmodeled_descriptors(void) {
  /* A closed standard stream would be filled by the first file opened; bypass
   * before any is. */
  for (int fd = 0; fd < 3; fd++) {
    if (fcntl(fd, F_GETFD) < 0)
      return errno == EBADF ? 1 : -1;
  }
  return scan_descriptors(getpid(), 0, NULL);
}

static int reset_signals(void) {
  sigset_t empty;
  sigemptyset(&empty);
  if (sigprocmask(SIG_SETMASK, &empty, NULL) < 0)
    return -1;
  for (int number = 1; number < NSIG; number++)
    signal(number, SIG_DFL);
  return 0;
}

/* Hold the sandbox's launch context for its owner after proving a script's read
 * position. */
static int probe_context(const char *root, const char *script) {
  char cwd[PATH_MAX];
  char ready;
  int status;
  if (reset_signals() < 0 || !getcwd(cwd, sizeof(cwd)) || strcmp(cwd, root))
    return 70;
  pid_t child = fork();
  if (child == 0) {
    execl(script, script, (char *)NULL);
    _exit(127);
  }
  if (child < 0 || waitpid(child, &status, 0) < 0 || !WIFEXITED(status) ||
      WEXITSTATUS(status) != 42)
    return 71;
  pid_t pid = getpid();
  return transfer(3, &pid, sizeof(pid), 1) == 0 && transfer(3, &ready, 1, 0) == 0 && ready == 'R'
             ? 0
             : 70;
}

static int open_tracee_output(struct decision_job *job, unsigned fd) {
  int duplicate = duplicate_tracee_fd(job, fd);
  if (duplicate >= 0)
    return duplicate;
  char path[64];
  if (snprintf(path, sizeof(path), "/proc/%ld/fd/%u", (long)job->pid, fd) >= (int)sizeof(path)) {
    errno = ENAMETOOLONG;
    return -1;
  }
  /* This fallback opens a new description; never change flags on a pidfd
   * duplicate. */
  int output = open(path, O_WRONLY | O_CLOEXEC | O_NONBLOCK);
  if (output < 0)
    return -1;
  struct stat state;
  int flags = fcntl(output, F_GETFL);
  if (fstat(output, &state) == 0 && S_ISFIFO(state.st_mode) && flags >= 0 &&
      fcntl(output, F_SETFL, flags & ~(O_NONBLOCK | 0x8000)) >= 0)
    return output;
  close(output);
  return -1;
}

/* Only the tracer thread may mutate a held image. Each job owns its reply
 * channel. */
static int request_tracer(struct decision_job *job, unsigned code) {
  char reply;
  return transfer(job->channel[1], &code, sizeof(code), 1) < 0 ||
                 transfer(job->channel[1], &reply, 1, 0) < 0 || reply != 'Y'
             ? -1
             : 0;
}

/* A nonnegative return keeps the connection until the continued tracee exits.
 */
static int cwd_within_root(pid_t pid, const char *root) {
  if (!root || !*root)
    return 1;
  char link_path[64];
  char cwd[PATH_MAX];
  if (snprintf(link_path, sizeof(link_path), "/proc/%ld/cwd", (long)pid) >= (int)sizeof(link_path))
    return 1;
  ssize_t len = readlink(link_path, cwd, sizeof(cwd) - 1);
  if (len <= 0)
    return 1;
  cwd[len] = '\0';
  size_t root_len = strlen(root);
  while (root_len > 1 && root[root_len - 1] == '/')
    root_len--;
  if (root_len == 1 && root[0] == '/')
    return cwd[0] == '/';
  return (size_t)len >= root_len && !memcmp(cwd, root, root_len) &&
         (cwd[root_len] == '\0' || cwd[root_len] == '/');
}

static int has_shared_context_sibling(struct traced_process *processes, struct traced_process *self) {
#ifdef SYS_kcmp
  for (struct traced_process *other = processes; other; other = other->next) {
    if (other == self || other->historical || other->pid == self->pid)
      continue;
    long same_files = syscall(SYS_kcmp, self->pid, other->pid, KCMP_FILES, 0, 0);
    if (same_files == 0 || (same_files < 0 && errno != ESRCH))
      return 1;
    long same_fs = syscall(SYS_kcmp, self->pid, other->pid, KCMP_FS, 0, 0);
    if (same_fs == 0 || (same_fs < 0 && errno != ESRCH))
      return 1;
  }
  return 0;
#else
  (void)processes;
  (void)self;
  return 1;
#endif
}

static int actor_decision(struct decision_job *job) {
  if (!job->probe && scan_descriptors(job->pid, 1, NULL) != 0)
    return -1;
  int connection = job->connection = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (connection < 0)
    return -1;
  struct sockaddr_un address = {.sun_family = AF_UNIX};
  if (strlen(job->socket_path) >= sizeof(address.sun_path))
    return -1;
  strcpy(address.sun_path, job->socket_path);
  if (connect(connection, (struct sockaddr *)&address, sizeof(address)) < 0)
    return -1;
  char line[PI_HELD_LINE_BYTES];
  int length =
      job->probe
          ? snprintf(line, sizeof(line),
                     "{\"token\":\"%s\",\"execution\":\"%s\",\"pid\":%ld,\"tracer\":%ld,\"probe\":%d}\n",
                     job->token, job->execution_id, (long)job->pid, (long)getpid(), job->probe)
          : snprintf(line, sizeof(line),
                     "{\"token\":\"%s\",\"execution\":\"%s\",\"pid\":%ld,\"tracer\":%ld}\n",
                     job->token, job->execution_id, (long)job->pid, (long)getpid());
  if (length <= 0 || length >= (int)sizeof(line) ||
      transfer(connection, line, (size_t)length, 1) < 0 ||
      read_line(connection, line, sizeof(line)) < 0)
    return -1;
  if (!strcmp(line, "C"))
    return -1;
  if (!strcmp(line, "F"))
    return -2;
  if (!strcmp(line, "O"))
    return connection;
  int deferred_barrier = 0;
  int isolated = 0;
  if (job->probe) {
    if (job->probe == 2 && !strncmp(line, "Z ", 2)) {
      isolated = 1;
    } else if (!strncmp(line, "Q ", 2)) {
      deferred_barrier = 1;
    } else {
      if (strcmp(line, "B"))
        return -1;
      if (request_tracer(job, TRACER_CMD_ACQUIRE_BARRIER) < 0)
        return -1;
      if (scan_descriptors(job->pid, 1, NULL) != 0) {
        (void)transfer(connection, "N\n", 2, 1);
        return -1;
      }
      if (transfer(connection, "R\n", 2, 1) < 0 || read_line(connection, line, sizeof(line)) < 0)
        return -1;
      if (!strcmp(line, "C"))
        return -1;
      if (!strcmp(line, "F"))
        return -2;
      if (!strcmp(line, "O"))
        return connection;
    }
  }
  unsigned code;
  size_t total;
  unsigned flags1 = 0, flags2 = 0;
  int consumed = 0;
  if (!deferred_barrier && !isolated && strncmp(line, "P ", 2))
    goto decline;
  if (sscanf(line + 2, "%u %u %zu %u %u%n", &code, &job->count, &total, &flags1, &flags2, &consumed) == 5 &&
      line[2 + consumed] == '\0') {
    if ((flags1 | flags2) & ~(unsigned)(O_APPEND | O_NONBLOCK))
      goto decline;
    job->has_output_flags = 1;
    job->output_flags[0] = flags1;
    job->output_flags[1] = flags2;
  } else if (sscanf(line + 2, "%u %u %zu%n", &code, &job->count, &total, &consumed) == 3 &&
             line[2 + consumed] == '\0') {
    job->has_output_flags = 0;
  } else {
    goto decline;
  }
  if (code > 255 || job->count > PI_HELD_OUTPUT_EVENTS || total > PI_HELD_OUTPUT_BYTES)
    goto decline;
  job->events = calloc(job->count + 1, sizeof(*job->events));
  if (!job->events)
    goto decline;
  size_t received = 0;
  for (unsigned index = 0; index < job->count; index++) {
    struct output_event *event = &job->events[index];
    if (read_line(connection, line, sizeof(line)) < 0 ||
        sscanf(line, "O %u %zu", &event->fd, &event->length) != 2 ||
        (event->fd != 1 && event->fd != 2) || event->length > total - received)
      goto decline;
    if (event->length && (!(event->data = malloc(event->length)) ||
                          transfer(connection, event->data, event->length, 0) < 0))
      goto decline;
    received += event->length;
  }
  if (received != total)
    goto decline;
  if (isolated && job->has_output_flags)
    goto decline;
  if (deferred_barrier) {
    if (request_tracer(job, TRACER_CMD_ACQUIRE_BARRIER) < 0 || scan_descriptors(job->pid, 1, NULL) != 0)
      goto decline;
  }
  if (job->has_output_flags) {
    /* Status-flag replay must mutate the tracee's shared OFDs via pidfd_getfd; decline otherwise. */
    for (unsigned fd = 1; fd <= 2; fd++) {
      pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, NULL);
      job->outputs[fd] = duplicate_tracee_fd(job, fd);
      pthread_setcancelstate(PTHREAD_CANCEL_ENABLE, NULL);
      if (job->outputs[fd] < 0)
        goto decline;
    }
  }
  for (unsigned index = 0; index < job->count; index++) {
    unsigned fd = job->events[index].fd;
    if (job->outputs[fd] < 0) {
      pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, NULL);
      job->outputs[fd] = open_tracee_output(job, fd);
      pthread_setcancelstate(PTHREAD_CANCEL_ENABLE, NULL);
      if (job->outputs[fd] < 0)
        goto decline;
    }
  }
  if (isolated) {
    if (!job->count) {
      if (request_tracer(job, TRACER_CMD_ARM_AND_RELEASE_BASE + code) < 0 ||
          transfer(connection, "D\n", 2, 1) < 0)
        return -2;
      return -1;
    }
    if (request_tracer(job, TRACER_CMD_ARM_AND_RELEASE_BASE + 125u) < 0)
      return -2;
  } else {
    if (transfer(connection, "S\n", 2, 1) < 0 || read_line(connection, line, sizeof(line)) < 0)
      return -1;
    if (!strcmp(line, "X")) {
      if (!job->count && !job->has_output_flags) {
        if (request_tracer(job, TRACER_CMD_ARM_AND_RELEASE_BASE + code) < 0 ||
            transfer(connection, "D\n", 2, 1) < 0)
          return -2;
        return -1;
      }
      if (request_tracer(job, TRACER_CMD_ARM_AND_RELEASE_BASE + 125u) < 0)
        return -2;
    } else if (!strcmp(line, "G")) {
      if (request_tracer(job, 125) < 0)
        return -2;
      if (transfer(connection, "A\n", 2, 1) < 0 || read_line(connection, line, sizeof(line)) < 0 ||
          strcmp(line, "R"))
        return -2;
      if (job->release_barrier && request_tracer(job, TRACER_CMD_RELEASE_BARRIER) < 0)
        return -2;
    } else {
      return -1;
    }
  }
  for (unsigned index = 0; index < job->count; index++) {
    struct output_event *event = &job->events[index];
    if (transfer(job->outputs[event->fd], event->data, event->length, 1) < 0) {
      if (errno != EPIPE || request_tracer(job, TRACER_CMD_SIGNAL_BASE + SIGPIPE) < 0 ||
          transfer(connection, "D\n", 2, 1) < 0)
        return -2;
      return -1;
    }
  }
  if (job->has_output_flags) {
    for (unsigned fd = 1; fd <= 2; fd++) {
      int current = fcntl(job->outputs[fd], F_GETFL);
      if (current < 0)
        return -2;
      int target = (current & ~(O_APPEND | O_NONBLOCK)) | (int)(job->output_flags[fd - 1] & (O_APPEND | O_NONBLOCK));
      if (target != current && fcntl(job->outputs[fd], F_SETFL, target) < 0)
        return -2;
    }
  }
  if (request_tracer(job, code) < 0 || transfer(connection, "D\n", 2, 1) < 0)
    return -2;
  return -1;
decline:
  (void)transfer(connection, "N\n", 2, 1);
  return -1;
}

static void *decide_process(void *argument) {
  struct decision_job *job = argument;
  sigset_t blocked;
  sigemptyset(&blocked);
  sigaddset(&blocked, SIGPIPE);
  pthread_sigmask(SIG_BLOCK, &blocked, NULL);
  job->result = actor_decision(job);
  shutdown(job->channel[1], SHUT_WR);
  return NULL;
}

static void free_job(struct decision_job *job) {
  close(job->channel[0]);
  close(job->channel[1]);
  close(job->connection);
  close(job->pidfd);
  for (unsigned fd = 1; fd <= 2; fd++)
    close(job->outputs[fd]);
  if (job->events) {
    for (unsigned index = 0; index < job->count; index++)
      free(job->events[index].data);
    free(job->events);
  }
  free(job);
}

static int start_decision(struct traced_process *process, const char *socket_path,
                          const char *token, const char *execution_id, int release_barrier,
                          int probe) {
  struct user_regs_struct registers;
  if (ptrace(PTRACE_GETREGS, process->pid, 0, &registers) < 0 || registers.cs != 0x33)
    return -1;
  struct decision_job *job = calloc(1, sizeof(*job));
  if (!job)
    return -1;
  *job = (struct decision_job){.pid = process->pid,
                               .socket_path = socket_path,
                               .token = token,
                               .execution_id = execution_id,
                               .channel = {-1, -1},
                               .connection = -1,
                               .pidfd = -1,
                               .outputs = {-1, -1, -1},
                               .result = -1,
                               .release_barrier = release_barrier,
                               .probe = probe};
  if (socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, job->channel) < 0 ||
      pthread_create(&job->thread, NULL, decide_process, job) != 0) {
    free_job(job);
    return -1;
  }
  process->job = job;
  return 0;
}

/* A reply either advances staging, completes observation, or poisons execution. */
static int advance_decision(struct traced_process *item, int descriptors, pid_t *barrier) {
  struct decision_job *job = item->job;
  unsigned code;
  ssize_t received = recv(job->channel[0], &code, sizeof(code), MSG_DONTWAIT);
  if (received == sizeof(code)) {
    char reply;
    if (code == TRACER_CMD_ACQUIRE_BARRIER) {
      if (descriptors && !item->historical) {
        item->pending = 1;
        item->awaiting_barrier = 1;
        return 0;
      }
      reply = 'N';
    } else if (code == TRACER_CMD_RELEASE_BARRIER && descriptors && item->armed) {
      item->pending = 0;
      item->awaiting_barrier = 0;
      if (*barrier == item->pid)
        *barrier = 0;
      reply = 'Y';
    } else if (code >= TRACER_CMD_ARM_AND_RELEASE_BASE &&
               code <= TRACER_CMD_ARM_AND_RELEASE_BASE + 255u) {
      item->armed = 1;
      if (replace_with_exit(item->pid, code - TRACER_CMD_ARM_AND_RELEASE_BASE) < 0) {
        reply = 'N';
      } else {
        if (descriptors) {
          item->pending = 0;
          item->awaiting_barrier = 0;
          if (*barrier == item->pid)
            *barrier = 0;
        }
        reply = 'Y';
      }
    } else if (code == TRACER_CMD_SIGNAL_BASE + SIGPIPE && item->armed) {
      reply = kill(item->pid, SIGPIPE) < 0 ? 'N' : 'Y';
    } else {
      item->armed = 1;
      reply = code > 255 || replace_with_exit(item->pid, code) < 0 ? 'N' : 'Y';
    }
    return send(job->channel[0], &reply, 1, MSG_NOSIGNAL) == 1 ? 0 : -1;
  }
  if (received == 0) {
    pthread_join(job->thread, NULL);
    int result = job->result;
    int had_barrier = job->release_barrier || item->awaiting_barrier;
    if (result >= 0) {
      item->fd = result;
      job->connection = -1;
    }
    free_job(job);
    item->job = NULL;
    item->awaiting_barrier = 0;
    return result == -2 ? -1 : (had_barrier ? 2 : 1);
  }
  return received < 0 && (errno == EAGAIN || errno == EINTR) ? 0 : -1;
}

static void finish_observation(struct traced_process *observer, int completed) {
  if (observer->job) {
    pthread_cancel(observer->job->thread);
    pthread_join(observer->job->thread, NULL);
    free_job(observer->job);
    observer->job = NULL;
  }
  if (observer->fd >= 0) {
    (void)transfer(observer->fd, completed ? "D\n" : "C\n", 2, 1);
    close(observer->fd);
    observer->fd = -1;
  }
}

static int track_process(struct traced_process **processes, pid_t pid) {
  struct traced_process *observer = malloc(sizeof(*observer));
  if (!observer)
    return -1;
  *observer = (struct traced_process){.pid = pid, .fd = -1, .next = *processes};
  *processes = observer;
  return 0;
}

static void release_process(struct traced_process **processes, pid_t pid, int completed) {
  struct traced_process **cursor = processes;
  while (*cursor) {
    struct traced_process *observer = *cursor;
    if (observer->pid != pid) {
      cursor = &observer->next;
      continue;
    }
    *cursor = observer->next;
    finish_observation(observer, completed);
    free(observer);
  }
}

/* No decision remains. Detach ready tracees; blocked vfork parents stay
 * protected until their child execs or exits.
 */
static int release_tracees(struct traced_process **processes, int *acknowledged) {
  int live = 0;
  int waiting = 0;
  for (struct traced_process *item = *processes; item;) {
    if (!item->historical) {
      if (item->stop == TRACE_STOPPED && !item->awaiting_parent) {
        if (ptrace(PTRACE_DETACH, item->pid, 0, item->delivered) < 0 && errno != ESRCH)
          return -1;
        release_process(processes, item->pid, 0);
        item = *processes;
        live = waiting = 0;
        continue;
      }
      live = 1;
      waiting |= !item->vforking;
      if (ptrace(PTRACE_INTERRUPT, item->pid, 0, 0) < 0 && errno != ESRCH && errno != EIO)
        return -1;
    }
    item = item->next;
  }
  if (!waiting && !*acknowledged) {
    for (struct traced_process *item = *processes; item; item = item->next)
      finish_observation(item, 0);
    (void)transfer(STDOUT_FILENO, "R", 1, 1);
    close(STDOUT_FILENO);
    *acknowledged = 1;
  }
  return live;
}

/* An ordinary caller cannot lend either saved IDs or capabilities to a reusable
 * image. */
static int process_owned(pid_t pid, struct process_credentials *value) {
  if (process_credentials(pid, value) < 0 || value->permitted || value->effective ||
      value->inheritable || value->ambient)
    return 0;
  for (unsigned i = 0; i < 4; i++)
    if (value->uid[i] != getuid() || value->gid[i] != getgid())
      return 0;
  return 1;
}

static int attach_owned(pid_t root, long flags) {
  struct ucred peer;
  socklen_t length = sizeof(peer);
  struct process_credentials caller;
  struct process_credentials child;
  struct process_credentials observer;
  if (getsockopt(3, SOL_SOCKET, SO_PEERCRED, &peer, &length) < 0 || length != sizeof(peer) ||
      peer.pid != getppid() || peer.uid != getuid() || peer.gid != getgid() ||
      !process_owned(peer.pid, &caller) || !process_owned(root, &child) ||
      child.parent != (unsigned)peer.pid || process_credentials(getpid(), &observer) < 0)
    return -1;
  unsigned long long extra = 1ULL << CAP_SYS_PTRACE;
  if (!child.no_new_privileges && !(observer.effective & extra))
    return -1;
  if (observer.permitted & ~extra || observer.effective & ~extra || observer.inheritable ||
      observer.ambient)
    return -1;
  int parent = syscall(SYS_pidfd_open, peer.pid, 0);
  int target = syscall(SYS_pidfd_open, root, 0);
  int result = -1;
  struct pollfd alive[2] = {{.fd = parent, .events = POLLIN}, {.fd = target, .events = POLLIN}};
  if (parent >= 0 && target >= 0 && poll(alive, 2, 0) == 0 &&
      ptrace(PTRACE_SEIZE, root, 0, flags) == 0) {
    struct __user_cap_header_struct header = {_LINUX_CAPABILITY_VERSION_3, 0};
    struct __user_cap_data_struct empty[2] = {{0}, {0}};
    if (syscall(SYS_capset, &header, empty) == 0 && poll(alive, 2, 0) == 0 &&
        ptrace(PTRACE_INTERRUPT, root, 0, 0) == 0)
      result = 0;
  }
  close(parent);
  close(target);
  return result;
}

#define PI_HELD_FILTER_BYTES 65536u
#define PI_HELD_FILTER_HEADER 24u
#define PI_HELD_CMDLINE_MAX 32768u

struct held_filter {
  uint32_t seq;
  uint32_t intercept_all;
  uint32_t count;
  uint32_t used_bytes;
  uint32_t commands_complete;
  uint32_t cmd_count;
  uint8_t data[PI_HELD_FILTER_BYTES - PI_HELD_FILTER_HEADER];
};

struct pi_sha256 {
  uint32_t h[8];
  uint64_t total;
  uint8_t block[64];
  size_t fill;
};

static inline uint32_t pi_rotr32(uint32_t x, unsigned n) {
  return (x >> n) | (x << (32u - n));
}

static void pi_sha256_compress(struct pi_sha256 *ctx, const uint8_t b[64]) {
  static const uint32_t k[64] = {
      0x428a2f98u, 0x71374491u, 0xb5c0fbcfu, 0xe9b5dba5u, 0x3956c25bu, 0x59f111f1u, 0x923f82a4u, 0xab1c5ed5u,
      0xd807aa98u, 0x12835b01u, 0x243185beu, 0x550c7dc3u, 0x72be5d74u, 0x80deb1feu, 0x9bdc06a7u, 0xc19bf174u,
      0xe49b69c1u, 0xefbe4786u, 0x0fc19dc6u, 0x240ca1ccu, 0x2de92c6fu, 0x4a7484aau, 0x5cb0a9dcu, 0x76f988dau,
      0x983e5152u, 0xa831c66du, 0xb00327c8u, 0xbf597fc7u, 0xc6e00bf3u, 0xd5a79147u, 0x06ca6351u, 0x14292967u,
      0x27b70a85u, 0x2e1b2138u, 0x4d2c6dfcu, 0x53380d13u, 0x650a7354u, 0x766a0abbu, 0x81c2c92eu, 0x92722c85u,
      0xa2bfe8a1u, 0xa81a664bu, 0xc24b8b70u, 0xc76c51a3u, 0xd192e819u, 0xd6990624u, 0xf40e3585u, 0x106aa070u,
      0x19a4c116u, 0x1e376c08u, 0x2748774cu, 0x34b0bcb5u, 0x391c0cb3u, 0x4ed8aa4au, 0x5b9cca4fu, 0x682e6ff3u,
      0x748f82eeu, 0x78a5636fu, 0x84c87814u, 0x8cc70208u, 0x90befffau, 0xa4506cebu, 0xbef9a3f7u, 0xc67178f2u};
  uint32_t w[64];
  for (unsigned i = 0; i < 16; i++)
    w[i] = ((uint32_t)b[i * 4] << 24) | ((uint32_t)b[i * 4 + 1] << 16) |
           ((uint32_t)b[i * 4 + 2] << 8) | (uint32_t)b[i * 4 + 3];
  for (unsigned i = 16; i < 64; i++) {
    uint32_t s0 = pi_rotr32(w[i - 15], 7) ^ pi_rotr32(w[i - 15], 18) ^ (w[i - 15] >> 3);
    uint32_t s1 = pi_rotr32(w[i - 2], 17) ^ pi_rotr32(w[i - 2], 19) ^ (w[i - 2] >> 10);
    w[i] = w[i - 16] + s0 + w[i - 7] + s1;
  }
  uint32_t a = ctx->h[0], c0 = ctx->h[1], c1 = ctx->h[2], d = ctx->h[3];
  uint32_t e = ctx->h[4], f = ctx->h[5], g = ctx->h[6], h = ctx->h[7];
  for (unsigned i = 0; i < 64; i++) {
    uint32_t S1 = pi_rotr32(e, 6) ^ pi_rotr32(e, 11) ^ pi_rotr32(e, 25);
    uint32_t ch = (e & f) ^ (~e & g);
    uint32_t t1 = h + S1 + ch + k[i] + w[i];
    uint32_t S0 = pi_rotr32(a, 2) ^ pi_rotr32(a, 13) ^ pi_rotr32(a, 22);
    uint32_t maj = (a & c0) ^ (a & c1) ^ (c0 & c1);
    uint32_t t2 = S0 + maj;
    h = g; g = f; f = e; e = d + t1;
    d = c1; c1 = c0; c0 = a; a = t1 + t2;
  }
  ctx->h[0] += a; ctx->h[1] += c0; ctx->h[2] += c1; ctx->h[3] += d;
  ctx->h[4] += e; ctx->h[5] += f; ctx->h[6] += g; ctx->h[7] += h;
}

static void pi_sha256_init(struct pi_sha256 *ctx) {
  ctx->h[0] = 0x6a09e667u; ctx->h[1] = 0xbb67ae85u; ctx->h[2] = 0x3c6ef372u; ctx->h[3] = 0xa54ff53au;
  ctx->h[4] = 0x510e527fu; ctx->h[5] = 0x9b05688cu; ctx->h[6] = 0x1f83d9abu; ctx->h[7] = 0x5be0cd19u;
  ctx->total = 0;
  ctx->fill = 0;
}

static void pi_sha256_update(struct pi_sha256 *ctx, const uint8_t *data, size_t len) {
  ctx->total += (uint64_t)len;
  while (len > 0) {
    size_t take = 64u - ctx->fill;
    if (take > len) take = len;
    memcpy(ctx->block + ctx->fill, data, take);
    ctx->fill += take;
    data += take;
    len -= take;
    if (ctx->fill == 64u) {
      pi_sha256_compress(ctx, ctx->block);
      ctx->fill = 0;
    }
  }
}

static uint64_t pi_sha256_final_prefix64(struct pi_sha256 *ctx) {
  uint64_t bits = ctx->total * 8u;
  uint8_t pad = 0x80u;
  pi_sha256_update(ctx, &pad, 1);
  uint8_t zero = 0;
  while (ctx->fill != 56u)
    pi_sha256_update(ctx, &zero, 1);
  uint8_t be_bits[8];
  for (int i = 7; i >= 0; i--) {
    be_bits[i] = (uint8_t)(bits & 0xffu);
    bits >>= 8;
  }
  pi_sha256_update(ctx, be_bits, 8);
  return ((uint64_t)ctx->h[0] << 32) | (uint64_t)ctx->h[1];
}

static uint64_t pi_fnv1a64(const uint8_t *data, size_t len) {
  uint64_t h = 0xcbf29ce484222325ULL;
  for (size_t i = 0; i < len; i++) {
    h ^= (uint64_t)data[i];
    h *= 0x100000001b3ULL;
  }
  return h;
}

/* Compute exact 64-bit command tag matching JS processCommandKey for printable ASCII argv; return 0 to fall through. */
static int compute_cmdline_tag(pid_t pid, const char *exe_buf, size_t exe_len, uint64_t *out_tag) {
  static uint8_t cmdline[PI_HELD_CMDLINE_MAX + 1u];
  char path[64];
  snprintf(path, sizeof(path), "/proc/%ld/cmdline", (long)pid);
  int fd = open(path, O_RDONLY | O_CLOEXEC);
  if (fd < 0)
    return 0;
  size_t total = 0;
  for (;;) {
    ssize_t r = read(fd, cmdline + total, sizeof(cmdline) - total);
    if (r < 0) {
      if (errno == EINTR) continue;
      close(fd);
      return 0;
    }
    if (r == 0) break;
    total += (size_t)r;
    if (total > PI_HELD_CMDLINE_MAX) {
      close(fd);
      return 0;
    }
  }
  close(fd);
  if (total == 0)
    return 0;
  if (cmdline[total - 1] == '\0')
    total--;
  struct pi_sha256 sha;
  pi_sha256_init(&sha);
  static const uint8_t open_arr[2] = {'[', '"'};
  static const uint8_t sep_arr[3] = {'"', ',', '"'};
  static const uint8_t close_arr[2] = {'"', ']'};
  static const uint8_t esc_q[2] = {'\\', '"'};
  static const uint8_t esc_b[2] = {'\\', '\\'};
  pi_sha256_update(&sha, open_arr, sizeof(open_arr));
  size_t run_start = 0;
  for (size_t i = 0; i < total; i++) {
    uint8_t c = cmdline[i];
    if (c >= 0x20u && c <= 0x7eu && c != '"' && c != '\\')
      continue;
    if (i > run_start)
      pi_sha256_update(&sha, cmdline + run_start, i - run_start);
    if (c == 0) {
      pi_sha256_update(&sha, sep_arr, sizeof(sep_arr));
    } else if (c == '"') {
      pi_sha256_update(&sha, esc_q, sizeof(esc_q));
    } else if (c == '\\') {
      pi_sha256_update(&sha, esc_b, sizeof(esc_b));
    } else {
      return 0;
    }
    run_start = i + 1;
  }
  if (total > run_start)
    pi_sha256_update(&sha, cmdline + run_start, total - run_start);
  pi_sha256_update(&sha, close_arr, sizeof(close_arr));
  uint64_t argv_prefix = pi_sha256_final_prefix64(&sha);
  *out_tag = pi_fnv1a64((const uint8_t *)exe_buf, exe_len) ^ argv_prefix;
  return 1;
}

static const struct held_filter *open_held_filter(const char *path) {
  if (!path || !*path)
    return NULL;
  int fd = open(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
  if (fd < 0)
    return NULL;
  struct stat st;
  if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode) || st.st_uid != getuid() ||
      st.st_size < (off_t)PI_HELD_FILTER_BYTES) {
    close(fd);
    return NULL;
  }
  void *mapped = mmap(NULL, PI_HELD_FILTER_BYTES, PROT_READ, MAP_SHARED, fd, 0);
  close(fd);
  return mapped == MAP_FAILED ? NULL : (const struct held_filter *)mapped;
}

/* Classify exec against shared-memory filter: 1 = known hit candidate (or unknown table), 0 = cold-only. */
static int filter_classify(const struct held_filter *filter, pid_t pid) {
  static uint8_t local[PI_HELD_FILTER_BYTES - PI_HELD_FILTER_HEADER];
  if (!filter)
    return 1;
  uint32_t seq1 = __atomic_load_n(&filter->seq, __ATOMIC_ACQUIRE);
  if ((seq1 & 1u) != 0)
    return 1;
  uint32_t mode = __atomic_load_n(&filter->intercept_all, __ATOMIC_RELAXED);
  if (mode != 0u)
    return 1;
  uint32_t count = __atomic_load_n(&filter->count, __ATOMIC_RELAXED);
  uint32_t used = __atomic_load_n(&filter->used_bytes, __ATOMIC_RELAXED);
  uint32_t cmds_complete = __atomic_load_n(&filter->commands_complete, __ATOMIC_RELAXED);
  uint32_t cmd_count = __atomic_load_n(&filter->cmd_count, __ATOMIC_RELAXED);
  if (used > sizeof(filter->data))
    return 1;
  if (count == 0) {
    __atomic_thread_fence(__ATOMIC_ACQUIRE);
    return __atomic_load_n(&filter->seq, __ATOMIC_RELAXED) == seq1 ? 0 : 1;
  }
  size_t tags_off = ((size_t)used + 7u) & ~(size_t)7u;
  size_t copy_len = used;
  if (cmds_complete) {
    if ((size_t)cmd_count > (sizeof(filter->data) - tags_off) / sizeof(uint64_t))
      return 1;
    copy_len = tags_off + (size_t)cmd_count * sizeof(uint64_t);
  }
  memcpy(local, filter->data, copy_len);
  __atomic_thread_fence(__ATOMIC_ACQUIRE);
  if (__atomic_load_n(&filter->seq, __ATOMIC_RELAXED) != seq1)
    return 1;
  char proc_exe[64];
  char exe_buf[PATH_MAX];
  snprintf(proc_exe, sizeof(proc_exe), "/proc/%ld/exe", (long)pid);
  ssize_t n = readlink(proc_exe, exe_buf, sizeof(exe_buf) - 1);
  if (n <= 0 || (size_t)n >= sizeof(exe_buf) - 1)
    return 1;
  exe_buf[n] = '\0';
  if (n >= 10 && !strcmp(exe_buf + n - 10, " (deleted)"))
    return 1;
  size_t pos = 0;
  uint32_t seen = 0;
  int exe_found = 0;
  while (pos < used && seen < count) {
    size_t len = strnlen((const char *)local + pos, used - pos);
    if (pos + len >= used)
      return 1;
    if (len == (size_t)n && memcmp(local + pos, exe_buf, len) == 0) {
      exe_found = 1;
      break;
    }
    pos += len + 1;
    seen++;
  }
  if (!exe_found)
    return seen == count ? 0 : 1;
  if (!cmds_complete)
    return 1;
  if (cmd_count == 0)
    return 0;
  uint64_t tag = 0;
  if (!compute_cmdline_tag(pid, exe_buf, (size_t)n, &tag))
    return 1;
  const uint64_t *tags = (const uint64_t *)(local + tags_off);
  size_t lo = 0, hi = cmd_count;
  while (lo < hi) {
    size_t mid = lo + ((hi - lo) >> 1);
    uint64_t cur = tags[mid];
    if (cur == tag)
      return 1;
    if (cur < tag)
      lo = mid + 1;
    else
      hi = mid;
  }
  return 0;
}

static int trace(const char *socket_path, const char *token, const char *execution_id, int skip,
                 unsigned skip_code, int descriptors, int skip_root, const char *source_root,
                 const char *filter_path, int cold_limit) {
  pid_t barrier = 0;
  sigset_t blocked;
  sigset_t original;
  sigemptyset(&blocked);
  sigaddset(&blocked, SIGCHLD);
  sigaddset(&blocked, SIGPIPE);
  if (pthread_sigmask(SIG_BLOCK, &blocked, &original) != 0)
    return 70;
  int signals = signalfd(-1, &blocked, SFD_CLOEXEC | SFD_NONBLOCK);
  if (signals < 0)
    return 70;
  pid_t root;
  if (transfer(3, &root, sizeof(root), 0) < 0 || root <= 0)
    return 71;
  long flags = options;
  if (attach_owned(root, flags) < 0)
    return 72;
  const struct held_filter *filter = open_held_filter(filter_path);
  int cold_remaining = cold_limit > 0 ? cold_limit : 0;
  int status = 0;
  int root_status = -1;
  enum { OBSERVING, RETIRE_REQUESTED, DRAINING } phase = OBSERVING;
  int acknowledged = 0;
  int admitted = 0;
  int launched = 0;
  struct traced_process *processes = NULL;
  struct pollfd *polling = NULL;
  size_t capacity = 0;
  if (track_process(&processes, root) < 0) {
    kill(root, SIGKILL);
    goto fatal;
  }
  for (;;) {
    struct pollfd control = {.fd = STDIN_FILENO, .events = POLLIN};
    if (phase == OBSERVING && poll(&control, 1, 0) > 0)
      phase = RETIRE_REQUESTED;
    struct signalfd_siginfo notification;
    while (read(signals, &notification, sizeof(notification)) > 0) {
    }
    for (struct traced_process *item = processes; item; item = item->next) {
      struct decision_job *job = item->job;
      if (!job)
        continue;
      int result = advance_decision(item, descriptors, &barrier);
      if (result < 0)
        goto fatal;
      if (result > 0) {
        item->armed = 0;
        if (descriptors) {
          if (result == 2) {
            item->pending = 0;
            if (barrier == item->pid)
              barrier = 0;
          } else if (!barrier && !item->awaiting_parent) {
            if (ptrace(PTRACE_CONT, item->pid, 0, 0) < 0 && errno != ESRCH)
              goto fatal;
            item->stop = TRACE_RUNNING;
          }
        } else {
          if (ptrace(PTRACE_CONT, item->pid, 0, 0) < 0 && errno != ESRCH)
            goto fatal;
          item->stop = TRACE_RUNNING;
        }
      }
    }
  manage_descriptors:
    if (descriptors && phase != DRAINING) {
      if (phase != OBSERVING) {
        for (struct traced_process *item = processes; item; item = item->next) {
          if (item->awaiting_barrier && item->job) {
            char no = 'N';
            (void)send(item->job->channel[0], &no, 1, MSG_NOSIGNAL);
            item->awaiting_barrier = 0;
            item->pending = 0;
            if (barrier == item->pid)
              barrier = 0;
          }
        }
      }
      if (!barrier)
        for (struct traced_process *item = processes; item; item = item->next)
          if (item->pending && !item->historical) {
            barrier = item->pid;
            break;
          }
      int ready = 1;
      for (struct traced_process *item = processes; item; item = item->next) {
        /* While its vfork child retains the address space a parent runs nothing: it
         * cannot stop, and needs not. */
        if (item->historical || item->stop != TRACE_RUNNING || item->vforking)
          continue;
        ready = 0;
        if (barrier && ptrace(PTRACE_INTERRUPT, item->pid, 0, 0) < 0 && errno != ESRCH &&
            errno != EIO)
          goto fatal;
      }
      for (struct traced_process *item = processes; item; item = item->next) {
        if (item->historical || item->stop == TRACE_RUNNING)
          continue;
        if (barrier) {
          if (ready && item->pid == barrier) {
            if (item->awaiting_barrier && item->job) {
              char yes = 'Y';
              item->awaiting_barrier = 0;
              item->job->release_barrier = 1;
              if (send(item->job->channel[0], &yes, 1, MSG_NOSIGNAL) != 1)
                goto fatal;
            } else if (!item->job &&
                       start_decision(item, socket_path, token, execution_id, 1, 0) < 0) {
              item->pending = 0;
              barrier = 0;
              goto manage_descriptors;
            }
          }
        } else if (!item->job && !item->awaiting_parent) {
          if (ptrace(item->stop == TRACE_GROUP_STOP ? PTRACE_LISTEN : PTRACE_CONT, item->pid, 0, item->delivered) <
                  0 &&
              errno != ESRCH)
            goto fatal;
          item->stop = TRACE_RUNNING;
          item->delivered = 0;
        }
      }
    }
    if (phase != OBSERVING || (root_status >= 0 && !barrier)) {
      int busy = 0;
      for (struct traced_process *item = processes; item; item = item->next)
        busy |= item->job != NULL;
      if (!busy) {
        phase = DRAINING;
        int live = release_tracees(&processes, &acknowledged);
        if (live < 0)
          goto fatal;
        if (!live)
          break;
      }
    }
    for (;;) {
    pid_t pid = waitpid(-1, &status, __WALL | WNOHANG | __WNOTHREAD);
    if (pid < 0) {
      if (errno == EINTR)
        continue;
      if (errno == ECHILD)
        goto done_trace;
      goto fatal;
    }
    if (pid == 0) {
      if (descriptors && phase == OBSERVING && !barrier) {
        for (struct traced_process *item = processes; item; item = item->next)
          if (!item->historical && item->stop != TRACE_RUNNING && !item->job && !item->awaiting_parent)
            goto outer_loop;
      }
      size_t count = 2;
      for (struct traced_process *item = processes; item; item = item->next)
        if (item->job)
          count++;
      if (count > capacity) {
        struct pollfd *grown = realloc(polling, count * sizeof(*polling));
        if (!grown)
          goto fatal;
        polling = grown;
        capacity = count;
      }
      polling[0] = (struct pollfd){.fd = signals, .events = POLLIN};
      polling[1] = (struct pollfd){.fd = phase != OBSERVING ? -1 : STDIN_FILENO, .events = POLLIN};
      count = 2;
      for (struct traced_process *item = processes; item; item = item->next)
        if (item->job)
          polling[count++] = (struct pollfd){.fd = item->job->channel[0], .events = POLLIN};
      if (poll(polling, count, -1) < 0 && errno != EINTR)
        goto fatal;
      break;
    }
    if (WIFEXITED(status) || WIFSIGNALED(status)) {
      int was_barrier = (pid == barrier);
      if (was_barrier)
        barrier = 0;
      if (pid == root)
        root_status = status;
      for (struct traced_process *item = processes; item; item = item->next) {
        if (item->vforking == pid)
          item->vforking = 0;
        if (item->pid == pid && item->armed)
          goto fatal;
      }
      release_process(&processes, pid, 1);
      if (pid == root || barrier || was_barrier)
        break;
      continue;
    }
    if (!WIFSTOPPED(status))
      continue;
    unsigned event = (unsigned)status >> 16;
    int delivered = WSTOPSIG(status);
    struct traced_process *current = processes;
    while (current && (current->pid != pid || current->historical))
      current = current->next;
    /* waitpid may deliver an automatically attached child's stop before its
     * parent's fork event. */
    if (!current) {
      if (track_process(&processes, pid) < 0)
        goto fatal;
      current = processes;
      current->awaiting_parent = event == PTRACE_EVENT_STOP;
    }
    current->stop = TRACE_STOPPED;
    struct process_credentials credentials;
    if (!admitted) {
      int valid = phase == OBSERVING && pid == root && event == PTRACE_EVENT_STOP &&
                  process_owned(pid, &credentials) && credentials.parent == (unsigned)getppid();
      if (valid && ptrace(PTRACE_SETOPTIONS, root, 0, flags) < 0)
        goto fatal;
      if (!valid)
        phase = DRAINING;
      (void)transfer(3, valid ? "R" : "N", 1, 1);
      close(3);
      admitted = 1;
    }
    /* libuv's fork still contains the host's CLOEXEC pins. Start ancestry at
     * the actual launch, where only descriptors inherited by the program
     * remain. */
    int target_exec = event == PTRACE_EVENT_EXEC && (launched || !skip_root);
    if (event == PTRACE_EVENT_EXEC) {
      launched = 1;
      for (struct traced_process *item = processes; item; item = item->next)
        if (item->vforking == pid)
          item->vforking = 0;
    }
    if (event == PTRACE_EVENT_FORK || event == PTRACE_EVENT_VFORK || event == PTRACE_EVENT_CLONE) {
      if (!launched && descriptors)
        phase = DRAINING;
      unsigned long child;
      if (ptrace(PTRACE_GETEVENTMSG, pid, 0, &child) < 0)
        goto fatal;
      struct traced_process *known = processes;
      while (known && known->pid != (pid_t)child)
        known = known->next;
      if (!known && track_process(&processes, (pid_t)child) < 0)
        goto fatal;
      if (!known)
        known = processes;
      if (event == PTRACE_EVENT_VFORK)
        current->vforking = (pid_t)child;
      known->awaiting_parent = 0;
      if (known->stop != TRACE_RUNNING && phase == OBSERVING && !barrier && !known->pending && !known->job) {
        if (ptrace(known->stop == TRACE_GROUP_STOP ? PTRACE_LISTEN : PTRACE_CONT, known->pid, 0, known->delivered) < 0 &&
            errno != ESRCH)
          goto fatal;
        known->stop = TRACE_RUNNING;
        known->delivered = 0;
      }
    }
    if (phase != DRAINING && event == PTRACE_EVENT_STOP && delivered != SIGTRAP) {
      if (descriptors && (barrier || current->awaiting_parent || current->pending || current->job || phase != OBSERVING)) {
        current->stop = TRACE_GROUP_STOP;
        break;
      }
      if (ptrace(PTRACE_LISTEN, pid, 0, 0) < 0 && errno != ESRCH)
        goto fatal;
      current->stop = TRACE_RUNNING;
      continue;
    }
    if (event == PTRACE_EVENT_EXEC) {
      unsigned long previous;
      if (ptrace(PTRACE_GETEVENTMSG, pid, 0, &previous) < 0)
        goto fatal;
      /* A non-leader exec replaces its TID without a separate death
       * notification. */
      if ((pid_t)previous != pid) {
        release_process(&processes, (pid_t)previous, 0);
      }
    }
    if (target_exec) {
      if (phase != DRAINING && skip) {
        if (!process_owned(pid, &credentials)) {
          phase = DRAINING;
        } else if (replace_with_exit(pid, skip_code) < 0) {
          goto fatal;
        }
      }
      if (socket_path && phase == OBSERVING) {
        for (struct traced_process *item = processes; item; item = item->next) {
          if (item->pid != pid)
            continue;
          /* Earlier images still own completion of this process, including
           * later execs.
           */
          if (item->fd >= 0) {
            if (track_process(&processes, pid) < 0)
              goto fatal;
            item->historical = 1;
            item = processes;
            item->stop = TRACE_STOPPED;
          }
          int cls = filter_classify(filter, pid);
          if (cls == 0 && cold_remaining <= 0)
            break;
          if (!process_owned(pid, &credentials)) {
            phase = DRAINING;
            break;
          }
          int regular_stdio = 0;
          if ((source_root && !cwd_within_root(pid, source_root)) ||
              scan_descriptors(pid, 1, &regular_stdio) != 0)
            break;
          if (cls == 0 && regular_stdio)
            break;
          if (descriptors && has_shared_context_sibling(processes, item)) {
            if (cls == 0 && pid != root)
              cold_remaining--;
            item->pending = 1;
            break;
          }
          int probe_mode = descriptors ? (!barrier && !regular_stdio ? 2 : 1) : 0;
          if (start_decision(item, socket_path, token, execution_id, 0, probe_mode) == 0) {
            if (cls == 0 && pid != root)
              cold_remaining--;
            goto held;
          }
          break;
        }
      }
    }
    if (event != 0)
      delivered = 0;
    if (phase != OBSERVING || (descriptors && (barrier || current->awaiting_parent || current->pending || current->job))) {
      current->delivered = delivered;
      break;
    }
    if (ptrace(PTRACE_CONT, pid, 0, delivered) < 0 && errno != ESRCH)
      goto fatal;
    current->stop = TRACE_RUNNING;
    current->delivered = 0;
    continue;
  held:
    break;
    }
  outer_loop:;
  }
done_trace:
  while (processes)
    release_process(&processes, processes->pid, 0);
  free(polling);
  close(signals);
  if (filter)
    munmap((void *)filter, PI_HELD_FILTER_BYTES);
  pthread_sigmask(SIG_SETMASK, &original, NULL);
  if (root_status < 0)
    return phase != OBSERVING ? 0 : 125;
  if (WIFEXITED(root_status))
    return WEXITSTATUS(root_status);
  signal(WTERMSIG(root_status), SIG_DFL);
  raise(WTERMSIG(root_status));
  return 128 + WTERMSIG(root_status);
fatal:
  for (struct traced_process *item = processes; item; item = item->next) {
    kill(item->pid, SIGKILL);
    (void)ptrace(PTRACE_CONT, item->pid, 0, 0);
  }
  for (;;) {
    pid_t dead = waitpid(-1, &status, __WALL);
    if (dead > 0) {
      if (WIFSTOPPED(status)) {
        kill(dead, SIGKILL);
        (void)ptrace(PTRACE_CONT, dead, 0, 0);
      }
      continue;
    }
    if (errno == EINTR)
      continue;
    break;
  }
  while (processes)
    release_process(&processes, processes->pid, 0);
  free(polling);
  close(signals);
  if (filter)
    munmap((void *)filter, PI_HELD_FILTER_BYTES);
  return 125;
}

static int prepare_stdio(char *route, int closed_input) {
  int output_flags[2] = {-1, -1};
  /* ",<stdout>,<stderr>": status flags the target's outputs carry natively,
   * its parent's own (make's O_APPEND). */
  char *suffix = strchr(route, ',');
  if (suffix &&
      (*suffix++ = 0, sscanf(suffix, "%d,%d", &output_flags[0], &output_flags[1]) != 2 ||
                          output_flags[0] < 0 || output_flags[1] < 0))
    return 64;
  char *stack = strchr(route, ':');
  rlim_t stack_limit = 0;
  if (stack) {
    *stack++ = 0;
    char *end = stack + strlen(stack);
    errno = 0;
    stack_limit = !strcmp(stack, "unlimited") ? RLIM_INFINITY : strtoull(stack, &end, 10);
    if ((!isdigit((unsigned char)*stack) && strcmp(stack, "unlimited")) || *end || errno)
      return 64;
  }
  if (strspn(route, "012") != 2 || route[2])
    return 64;
  /* Save stdout's source before changing either endpoint, including swapped
   * routes. Route 0 discards into /dev/null; Node fills vacant stdio, so the
   * device opens above it.
   */
  int discard = memchr(route, '0', 2) ? open("/dev/null", O_WRONLY | O_CLOEXEC) : -1;
  int output = fcntl(route[0] == '0' ? discard : route[0] - '0', F_DUPFD_CLOEXEC, 3);
  if (output < 0)
    return 70;
  int routed =
      dup2(route[1] == '0' ? discard : route[1] - '0', 2) >= 0 && dup2(output, 1) >= 0;
  close(output);
  close(discard);
  if (!routed)
    return 70;
  if (reset_signals() < 0)
    return 70;
  if (closed_input && close(0) < 0 && errno != EBADF)
    return 70;
  for (int fd = 1; fd <= 2; fd++) {
    if (output_flags[fd - 1] < 0)
      continue;
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0 || fcntl(fd, F_SETFL,
                           (flags & ~(O_APPEND | O_NONBLOCK)) |
                               (output_flags[fd - 1] & (O_APPEND | O_NONBLOCK))) < 0)
      return 70;
  }
  if (stack) {
    struct rlimit limit;
    if (getrlimit(RLIMIT_STACK, &limit) < 0)
      return 70;
    limit.rlim_cur = stack_limit;
    if (setrlimit(RLIMIT_STACK, &limit) < 0)
      return 70;
  }
  return 0;
}

static int execute_stdio(char *route, char **command, int closed_input) {
  int err = prepare_stdio(route, closed_input);
  if (err)
    return err;
  char *executable = command[1];
  command[1] = command[0];
  execv(executable, command + 1);
  return errno == ENOENT ? 127 : 126;
}

#if !PI_SPEC_AUTHORITY_ONLY
#ifndef SYS_landlock_create_ruleset
#define SYS_landlock_create_ruleset 444
#endif
#ifndef SYS_landlock_add_rule
#define SYS_landlock_add_rule 445
#endif
#ifndef SYS_landlock_restrict_self
#define SYS_landlock_restrict_self 446
#endif
#define PI_LANDLOCK_CREATE_RULESET_VERSION (1U << 0)
#define PI_LANDLOCK_RULE_PATH_BENEATH 1

struct pi_landlock_ruleset_attr {
  uint64_t handled_access_fs;
  uint64_t handled_access_net;
};
struct pi_landlock_path_beneath_attr {
  uint64_t allowed_access;
  int32_t parent_fd;
} __attribute__((packed));

static int ns_read_str(const char *buf, size_t max_bytes, size_t *pos, const char **out) {
  if (*pos >= max_bytes)
    return -1;
  size_t len = strnlen(buf + *pos, max_bytes - *pos);
  if (*pos + len >= max_bytes)
    return -1;
  *out = buf + *pos;
  *pos += len + 1;
  return 0;
}

static int apply_ns_landlock(const char *const *writables, unsigned writable_count) {
  long abi = syscall(SYS_landlock_create_ruleset, NULL, 0, PI_LANDLOCK_CREATE_RULESET_VERSION);
  if (abi < 1)
    return -1;
  uint64_t fs_all = 0x1fffULL;
  if (abi >= 2)
    fs_all |= (1ULL << 13); /* REFER */
  if (abi >= 3)
    fs_all |= (1ULL << 14); /* TRUNCATE */
  uint64_t fs_ro = 0x0001ULL | 0x0004ULL | 0x0008ULL; /* EXECUTE | READ_FILE | READ_DIR */
  uint64_t fs_non_dir = fs_all & (0x0001ULL | 0x0002ULL | 0x0004ULL | (1ULL << 14));
  struct pi_landlock_ruleset_attr attr = {
      .handled_access_fs = fs_all,
      .handled_access_net = 0ULL, /* Network isolation is enforced by CLONE_NEWNET with private lo only. */
  };
  size_t attr_size = sizeof(attr.handled_access_fs);
  int ruleset = (int)syscall(SYS_landlock_create_ruleset, &attr, attr_size, 0);
  if (ruleset < 0)
    return -1;
  int root_fd = open("/", O_PATH | O_CLOEXEC);
  if (root_fd < 0) {
    close(ruleset);
    return -1;
  }
  struct pi_landlock_path_beneath_attr root_rule = {.allowed_access = fs_ro, .parent_fd = root_fd};
  int err = (int)syscall(SYS_landlock_add_rule, ruleset, PI_LANDLOCK_RULE_PATH_BENEATH,
                         &root_rule, 0);
  close(root_fd);
  if (err < 0) {
    close(ruleset);
    return -1;
  }
  for (unsigned i = 0; i < writable_count; i++) {
    if (!writables[i] || !writables[i][0])
      continue;
    int fd = open(writables[i], O_PATH | O_CLOEXEC);
    if (fd < 0)
      continue;
    struct stat st;
    if (fstat(fd, &st) == 0) {
      struct pi_landlock_path_beneath_attr rule = {
          .allowed_access = S_ISDIR(st.st_mode) ? fs_all : fs_non_dir,
          .parent_fd = fd,
      };
      (void)syscall(SYS_landlock_add_rule, ruleset, PI_LANDLOCK_RULE_PATH_BENEATH, &rule, 0);
    }
    close(fd);
  }
  if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) < 0) {
    close(ruleset);
    return -1;
  }
  err = (int)syscall(SYS_landlock_restrict_self, ruleset, 0);
  close(ruleset);
  return err < 0 ? -1 : 0;
}

static int bring_up_loopback(void) {
  int fd = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
  if (fd < 0)
    return -1;
  struct ifreq ifr;
  memset(&ifr, 0, sizeof(ifr));
  snprintf(ifr.ifr_name, sizeof(ifr.ifr_name), "lo");
  int ok = ioctl(fd, SIOCGIFFLAGS, &ifr) == 0;
  if (ok) {
    ifr.ifr_flags |= IFF_UP | IFF_RUNNING;
    ok = ioctl(fd, SIOCSIFFLAGS, &ifr) == 0;
  }
  close(fd);
  return ok ? 0 : -1;
}

static int apply_ns_seccomp(void) {
#if defined(__x86_64__)
  struct sock_filter filter[] = {
      BPF_STMT(BPF_LD | BPF_W | BPF_ABS, (unsigned)offsetof(struct seccomp_data, arch)),
      BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, AUDIT_ARCH_X86_64, 0, 4),
      BPF_STMT(BPF_LD | BPF_W | BPF_ABS, (unsigned)offsetof(struct seccomp_data, nr)),
      BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, 425 /* io_uring_setup */, 3, 0),
      BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, 426 /* io_uring_enter */, 2, 0),
      BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, 427 /* io_uring_register */, 1, 0),
      BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),
      BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | EPERM),
  };
  struct sock_fprog prog = {
      .len = (unsigned short)(sizeof(filter) / sizeof(filter[0])),
      .filter = filter,
  };
  return prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &prog) < 0 ? -1 : 0;
#else
  return 0;
#endif
}

static int execute_domain_ns(const char *id_str, const char *socket_path, const char *spec_path,
                             char **command) {
  char *end;
  errno = 0;
  unsigned long long id = strtoull(id_str, &end, 10);
  if (!id || errno || *end || strspn(id_str, "0123456789") != strlen(id_str))
    return 64;
  int sfd = open(spec_path, O_RDONLY | O_CLOEXEC);
  if (sfd < 0)
    return 70;
  struct stat st;
  if (fstat(sfd, &st) || st.st_size < 4 ||
      (size_t)st.st_size > (size_t)PI_DOMAIN_VALUES * 8 + 16384) {
    close(sfd);
    return 64;
  }
  size_t total = (size_t)st.st_size;
  char *buf = malloc(total + 1);
  if (!buf) {
    close(sfd);
    return 70;
  }
  size_t got = 0;
  while (got < total) {
    ssize_t n = read(sfd, buf + got, total - got);
    if (n <= 0) {
      if (n < 0 && errno == EINTR)
        continue;
      free(buf);
      close(sfd);
      return 70;
    }
    got += (size_t)n;
  }
  close(sfd);
  buf[total] = '\0';
  uint32_t payload_len = 0;
  memcpy(&payload_len, buf, 4);
  if (!payload_len || 4 + (size_t)payload_len > total ||
      payload_len > (size_t)PI_DOMAIN_VALUES * 8) {
    free(buf);
    return 64;
  }
  const char *payload = buf + 4;
  const char *tail = buf + 4 + payload_len;
  size_t tail_len = total - (4 + (size_t)payload_len);
  size_t tpos = 0;
  const char *cwd = NULL, *wcount_str = NULL;
  if (ns_read_str(tail, tail_len, &tpos, &cwd) ||
      ns_read_str(tail, tail_len, &tpos, &wcount_str)) {
    free(buf);
    return 64;
  }
  unsigned long wcount = strtoul(wcount_str, NULL, 10);
  if (wcount > 64) {
    free(buf);
    return 64;
  }
  const char *writables[64];
  for (unsigned long i = 0; i < wcount; i++) {
    if (ns_read_str(tail, tail_len, &tpos, &writables[i])) {
      free(buf);
      return 64;
    }
  }
  int ns_channel = pi_domain_connect(socket_path);
  if (ns_channel < 0) {
    free(buf);
    return 70;
  }
  if (unshare(CLONE_NEWUSER | CLONE_NEWNS | CLONE_NEWNET) < 0) {
    close(ns_channel);
    free(buf);
    return 70;
  }
  struct pi_domain_packet setup = {
      .operation = PI_DOMAIN_NS_SETUP,
      .count = (unsigned)((payload_len + 7) / 8),
      .domain = id,
  };
  memset(setup.values, 0, setup.count * 8);
  memcpy(setup.values, payload, payload_len);
  int setup_rc = pi_domain_exchange_fd(ns_channel, &setup);
  close(ns_channel);
  if (setup_rc || bring_up_loopback() < 0) {
    free(buf);
    return 70;
  }
  if (chdir(cwd) < 0) {
    free(buf);
    return 70;
  }
  struct rlimit zero_core = {.rlim_cur = 0, .rlim_max = 0};
  (void)setrlimit(RLIMIT_CORE, &zero_core);
  (void)prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0);
  if (apply_ns_landlock(writables, (unsigned)wcount) < 0 || apply_ns_seccomp() < 0) {
    free(buf);
    return 70;
  }
  int direct_exec = command[0] && (!strcmp(command[0], "--exec") || !strcmp(command[0], "--exec-closed-input"));
  if (direct_exec) {
    if (!command[1] || !command[2] || !command[3]) {
      free(buf);
      return 64;
    }
    int stdio_err = prepare_stdio(command[1], !strcmp(command[0], "--exec-closed-input"));
    if (stdio_err) {
      free(buf);
      return stdio_err;
    }
  }
  struct pi_domain_packet join = {.operation = PI_DOMAIN_JOIN, .domain = id};
  if (pi_domain_exchange(socket_path, &join)) {
    free(buf);
    return 70;
  }
  free(buf);
  if (direct_exec) {
    char *executable = command[3];
    command[3] = command[2];
    execv(executable, command + 3);
    return errno == ENOENT ? 127 : 126;
  }
  execvp(command[0], command);
  return errno == ENOENT ? 127 : 126;
}
#endif

int main(int argc, char **argv) {
  int observing =
      argc > 1 && (!strcmp(argv[1], "--attach") || !strcmp(argv[1], "--attach-skip-code") ||
                   !strcmp(argv[1], "--probe-observation"));
  if ((PI_SPEC_AUTHORITY_ONLY ? !observing : getauxval(AT_SECURE)) ||
      (observing && prctl(PR_SET_DUMPABLE, 0, 0, 0, 0) < 0))
    return 64;
  if (argc >= 3 && !strncmp(argv[1], "--output-channel=", 17)) {
    const char *text = argv[1] + 17;
    char *end;
    errno = 0;
    unsigned long channel = strtoul(text, &end, 10);
    if (!*text || errno || *end || channel < 3 || channel > INT_MAX)
      return 64;
    uint64_t endpoints[2];
    struct stat state;
    char ready;
    for (unsigned index = 0; index < 2; index++) {
      if (fstat(index + 1, &state) || (!S_ISSOCK(state.st_mode) && !S_ISFIFO(state.st_mode)))
        return 70;
      endpoints[index] = htole64(state.st_ino);
    }
    /* The parent records these inherited objects before any program can replace
     * them. */
    if (transfer((int)channel, endpoints, sizeof(endpoints), 1) ||
        transfer((int)channel, &ready, 1, 0) || ready != 'R')
      return 70;
    close((int)channel);
    execvp(argv[2], argv + 2);
    return 127;
  }
  if (argc >= 5 && !strcmp(argv[1], "--execution-domain")) {
    char *end;
    errno = 0;
    unsigned long long id = strtoull(argv[2], &end, 10);
    if (!id || errno || *end || strspn(argv[2], "0123456789") != strlen(argv[2]))
      return 64;
    struct pi_domain_packet packet = {.operation = PI_DOMAIN_JOIN, .domain = id};
    if (pi_domain_exchange(argv[3], &packet))
      return 70;
    execvp(argv[4], argv + 4);
    return 127;
  }
#if !PI_SPEC_AUTHORITY_ONLY
  if (argc >= 6 && !strcmp(argv[1], "--execution-domain-ns"))
    return execute_domain_ns(argv[2], argv[3], argv[4], argv + 5);
#endif
  if (argc == 2 && !strcmp(argv[1], "--probe-observation")) {
    struct process_credentials credentials;
    unsigned long long extra = 1ULL << CAP_SYS_PTRACE;
    return process_credentials(getpid(), &credentials) == 0 && !(credentials.permitted & ~extra) &&
                   !(credentials.effective & ~extra) && !credentials.inheritable &&
                   !credentials.ambient &&
                   (credentials.no_new_privileges || (credentials.effective & extra))
               ? 0
               : 77;
  }
  if (argc >= 2 && (!strcmp(argv[1], "--attach") || !strcmp(argv[1], "--attach-skip-code"))) {
    int probe = !strcmp(argv[1], "--attach-skip-code");
    if (probe && (argc != 3 || !*argv[2] || strspn(argv[2], "0123456789") != strlen(argv[2]) ||
                  strtoul(argv[2], NULL, 10) > 255))
      return 64;
    char *socket = getenv("PI_SPEC_HELD_EXEC_SOCKET");
    char *token = getenv("PI_SPEC_HELD_EXEC_TOKEN");
    char *id = getenv("PI_SPEC_HELD_EXEC_ID");
    char *descriptors = getenv("PI_SPEC_HELD_EXEC_DESCRIPTORS");
    char *skip = getenv("PI_SPEC_HELD_EXEC_ROOT");
    char *source_root = getenv("PI_SPEC_HELD_EXEC_SOURCE_ROOT");
    char *filter_path = getenv("PI_SPEC_HELD_EXEC_FILTER");
    char *cold_limit_env = getenv("PI_SPEC_HELD_EXEC_COLD_LIMIT");
    int cold_limit = 0;
    if (cold_limit_env && *cold_limit_env) {
      char *end = NULL;
      long parsed = strtol(cold_limit_env, &end, 10);
      if (end && !*end && parsed > 0)
        cold_limit = parsed > INT_MAX ? INT_MAX : (int)parsed;
    }
    if (!probe && (!socket || !token || !id))
      return 64;
    return trace(socket, token, id, probe, probe ? (unsigned)atoi(argv[2]) : 0,
                 descriptors && !strcmp(descriptors, "1"), !!skip, source_root, filter_path,
                 cold_limit);
  }
  if (argc >= 5 && (!strcmp(argv[1], "--exec") || !strcmp(argv[1], "--exec-closed-input")))
    return execute_stdio(argv[2], argv + 3, !strcmp(argv[1], "--exec-closed-input"));
  if (argc == 4 && !strcmp(argv[1], "--probe-context"))
    return probe_context(argv[2], argv[3]);
  if (argc == 2 && !strcmp(argv[1], "--probe-clean-fds")) {
    int extra = has_unmodeled_descriptors();
    return extra < 0 ? 70 : extra ? 65 : 0;
  }
#if !PI_SPEC_AUTHORITY_ONLY
  if (argc == 3 && !strcmp(argv[1], "--readonly-root-helper")) {
    char *end;
    errno = 0;
    long expected = strtol(argv[2], &end, 10);
    if (!*argv[2] || errno || *end || expected <= 0 || expected > INT_MAX)
      return 64;
    return run_readonly_root_helper((pid_t)expected);
  }
#endif
  return 64;
}
