#ifndef PI_EXECUTION_DOMAIN_H
#define PI_EXECUTION_DOMAIN_H

/* The collector owns observations; the application receives only read views. */
/* Capacity definitions shared with TypeScript are supplied through compiler
 * arguments; fixed kernel/ABI invariants stay pinned here. */
#ifndef PI_DOMAIN_LIMIT
#define PI_DOMAIN_LIMIT 256
#endif
#ifndef PI_DOMAIN_RECORDS
#define PI_DOMAIN_RECORDS 65536
#endif
#ifndef PI_DOMAIN_INFLIGHT_RECORDS
#define PI_DOMAIN_INFLIGHT_RECORDS 8192
#endif
#ifndef PI_DOMAIN_VERSION_RECORDS
#define PI_DOMAIN_VERSION_RECORDS 524288
#endif
#ifndef PI_DOMAIN_RING_BYTES
#define PI_DOMAIN_RING_BYTES (64 * 1024 * 1024)
#endif
#ifndef PI_DOMAIN_EXCHANGE_MS
#define PI_DOMAIN_EXCHANGE_MS 2000
#endif
#ifndef PI_DOMAIN_POLL_MS
#define PI_DOMAIN_POLL_MS 100
#endif
#ifndef PI_DOMAIN_NORMAL_WEIGHT
#define PI_DOMAIN_NORMAL_WEIGHT 100
#endif
#ifndef PI_DOMAIN_SPECULATION_WEIGHT
#define PI_DOMAIN_SPECULATION_WEIGHT 1
#endif
#ifndef PI_DOMAIN_RING_WAKEUP_BATCH
#define PI_DOMAIN_RING_WAKEUP_BATCH 256
#endif
#ifndef PI_DOMAIN_SERVER_MS
#define PI_DOMAIN_SERVER_MS 1000
#endif
#ifndef PI_DOMAIN_RETIRE_POLL_US
#define PI_DOMAIN_RETIRE_POLL_US 1000
#endif
#ifndef PI_DOMAIN_PARENT_DEPTH
#define PI_DOMAIN_PARENT_DEPTH 256
#endif
#ifndef PI_DOMAIN_UPDATE_ATTEMPTS
#define PI_DOMAIN_UPDATE_ATTEMPTS 32
#endif
#ifndef PI_DOMAIN_PENDING_OBJECTS
#define PI_DOMAIN_PENDING_OBJECTS 64
#endif
#ifndef PI_DOMAIN_DRAIN_ATTEMPTS
#define PI_DOMAIN_DRAIN_ATTEMPTS 8
#endif
#ifndef PI_DOMAIN_LINKS
#define PI_DOMAIN_LINKS 64
#endif
enum pi_domain_operation {
  PI_DOMAIN_HELLO,
  PI_DOMAIN_OPEN,
  PI_DOMAIN_JOIN,
  PI_DOMAIN_CLOSE = 4,
  PI_DOMAIN_WATCH,
  PI_DOMAIN_VERSION,
  PI_DOMAIN_CHANGES,
  PI_DOMAIN_TRACE = 11,
  PI_DOMAIN_EVENTS,
  PI_DOMAIN_ADMIT,
  PI_DOMAIN_KILL,
  PI_DOMAIN_OVERLAY_MOUNT,
  PI_DOMAIN_OVERLAY_UMOUNT,
  PI_DOMAIN_PRIORITY,
  PI_DOMAIN_NS_SETUP,
  PI_DOMAIN_NOTIFY = 20
};
struct pi_dev_proj_key {
  unsigned long long owner;
  unsigned long long dev;
};
struct pi_stat_proj_key {
  unsigned long long owner;
  unsigned long long dev;
  unsigned long long ino;
};
struct pi_stat_proj_val {
  unsigned long long src_dev;
  unsigned long long src_ino;
  unsigned long long src_nlink;
  unsigned long long phys_nlink;
  unsigned int src_mode;
  unsigned int phys_mode;
  unsigned int src_uid;
  unsigned int phys_uid;
  unsigned int src_gid;
  unsigned int phys_gid;
  unsigned long long src_rdev;
  unsigned long long phys_rdev;
  unsigned long long src_size;
  unsigned long long phys_size;
  unsigned long long src_blksize;
  unsigned long long phys_blksize;
  unsigned long long src_blocks;
  unsigned long long phys_blocks;
  long long src_atime_ns;
  long long phys_atime_ns;
  long long src_mtime_ns;
  long long phys_mtime_ns;
  long long src_ctime_ns;
  long long phys_ctime_ns;
  long long src_atime_sec;
  unsigned int src_atime_nsec;
  unsigned int src_mtime_nsec;
  long long src_mtime_sec;
  long long src_ctime_sec;
  unsigned int src_ctime_nsec;
  unsigned int atime_policy;
};
struct pi_domain_packet {
  unsigned int operation;
  unsigned int count;
  unsigned long long domain;
  unsigned long long values[PI_DOMAIN_VALUES];
};
struct pi_domain_inode {
  unsigned long long device;
  unsigned long long inode;
};
struct pi_domain_record {
  unsigned long long type;
  unsigned long long first;
  unsigned long long second;
};
#define PI_CHANGE_QUERY_VERSION 1ULL
#define PI_CHANGE_QUERY_BINDING 2ULL
#define PI_CHANGE_QUERY_NON_ATIME 4ULL
#define PI_CHANGE_QUERY_ENTRY 8ULL
#define PI_CHANGE_QUERY_MASK (PI_CHANGE_QUERY_VERSION | PI_CHANGE_QUERY_BINDING | PI_CHANGE_QUERY_NON_ATIME | PI_CHANGE_QUERY_ENTRY)
struct pi_object_version {
  unsigned long long version;
  unsigned long long active;
  unsigned long long uncertain;
  unsigned long long binding;
  unsigned long long binding_active;
  unsigned long long born;
  unsigned long long filesystem;
  unsigned long long non_atime_version;
};
struct pi_version_clock {
  unsigned long long version;
  unsigned long long lost;
  unsigned long long uncertain;
  unsigned long long active;
  unsigned long long memfd_device;
};
struct pi_domain_admission {
  unsigned long long descriptor;
  unsigned long long device;
  unsigned long long inode;
  unsigned long long filesystem;
  unsigned long long mode;
  long long writers;
  long long mappings;
  long long direct_io;
  long long inode_lock;
};
struct pi_domain_state {
  unsigned long long namespace_device;
  unsigned long long namespace_inode;
  unsigned long long mount_namespace;
  unsigned long long uncertain;
  unsigned long long recording;
  unsigned long long metadata_lost;
  unsigned long long metadata_records;
  unsigned int root_count;
  unsigned int ancestor_count;
  struct pi_domain_inode roots[PI_DOMAIN_ROOTS];
  struct pi_domain_inode ancestors[PI_DOMAIN_ANCESTORS];
};
/* Every record belongs to one owned cgroup. Kinds 0..12 are the sealed kernel
 * metadata/input ABI; kinds 13+ are eBPF execution-observer records using the same header. */
enum pi_execution_kind {
  PI_FORK = 13, PI_EXEC, PI_EXIT, PI_CALL, PI_PATH, PI_PATH2,
  PI_RETURN = 20, PI_OUTPUT, PI_UNIX_ADDRESS, PI_OPEN_FILE, PI_FD_USE, PI_EXEC_PROJECTION,
  PI_UNSUPPORTED_SYSCALL, PI_UNSUPPORTED_USE, PI_EXEC_CONTEXT, PI_EXEC_VEC
};
struct pi_event_file {
  unsigned long long inode;
  unsigned int device;
  unsigned short mode;
  unsigned short reserved;
  unsigned int flags;
  unsigned int padding;
};
#define PI_EXEC_MAX_GROUPS 128U
#define PI_EXEC_CPUMASK_BYTES 128U
#define PI_EXEC_NODEMASK_BYTES 64U
#define PI_EXEC_MAX_VEC_BYTES (256U * 1024U)
struct pi_exec_context {
  unsigned long long exec_version;
  struct pi_event_file fds[3];
  struct pi_event_file cwd;
  unsigned long long sig_blk;
  unsigned long long sig_ign;
  unsigned long long rlim[32];
  unsigned int flags;
  unsigned int umask;
  unsigned int uid, euid, gid, egid;
  unsigned int policy, priority;
  int nice;
  unsigned int ngroups;
  unsigned int cpumask_len;
  unsigned int nodemask_len;
  unsigned int arg_len;
  unsigned int env_len;
  char comm[16];
  unsigned char cpumask[PI_EXEC_CPUMASK_BYTES];
  unsigned char nodemask[PI_EXEC_NODEMASK_BYTES];
  unsigned int groups[PI_EXEC_MAX_GROUPS];
};
struct pi_domain_event {
  unsigned long long owner;
  unsigned long long task;
  unsigned long long time;
  unsigned long long id;
  unsigned long long kind;
  unsigned int size;
  int error;
  unsigned char bytes[PI_DOMAIN_EVENT_BYTES];
};

#ifndef PI_BPF_OBJECT
#include <errno.h>
#include <stddef.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

static inline ssize_t pi_domain_message(int channel, struct msghdr *message, int receiving) {
  struct timespec start;
  struct timespec now;
  if (clock_gettime(CLOCK_MONOTONIC, &start))
    return -1;
  size_t control = message->msg_controllen;
  for (;;) {
    message->msg_controllen = control;
    ssize_t bytes = receiving ? recvmsg(channel, message, MSG_TRUNC | MSG_CMSG_CLOEXEC)
                              : sendmsg(channel, message, MSG_NOSIGNAL);
    if (bytes >= 0 || errno != EINTR)
      return bytes;
    if (clock_gettime(CLOCK_MONOTONIC, &now))
      return -1;
    if ((now.tv_sec - start.tv_sec) * 1000 + (now.tv_nsec - start.tv_nsec) / 1000000 >=
        PI_DOMAIN_EXCHANGE_MS) {
      errno = ETIMEDOUT;
      return -1;
    }
  }
}

/* The owner is a foreground root process; application code never receives its
 * BPF handles or cgroup descriptors. Every operation has a bounded round trip.
 */
static inline int pi_domain_connect(const char *socket_path) {
  struct sockaddr_un address = {.sun_family = AF_UNIX};
  if (!socket_path || strlen(socket_path) >= sizeof(address.sun_path)) {
    errno = EINVAL;
    return -1;
  }
  strcpy(address.sun_path, socket_path);
  int channel = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
  if (channel < 0)
    return -1;
  struct timeval timeout = {.tv_sec = PI_DOMAIN_EXCHANGE_MS / 1000,
                            .tv_usec = PI_DOMAIN_EXCHANGE_MS % 1000 * 1000};
  struct ucred peer;
  socklen_t size = sizeof(peer);
  if (setsockopt(channel, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) ||
      setsockopt(channel, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) ||
      connect(channel, (struct sockaddr *)&address, sizeof(address)) ||
      getsockopt(channel, SOL_SOCKET, SO_PEERCRED, &peer, &size) || size != sizeof(peer) ||
      peer.uid) {
    int error = errno ? errno : EACCES;
    close(channel);
    errno = error;
    return -1;
  }
  return channel;
}

static inline int pi_domain_exchange_fd(int channel, struct pi_domain_packet *packet) {
  if (packet->count > PI_DOMAIN_VALUES) {
    errno = EINVAL;
    return -1;
  }
  int error = 0;
  unsigned operation = packet->operation;
  size_t bytes =
      offsetof(struct pi_domain_packet, values) + packet->count * sizeof(*packet->values);
  struct iovec vector = {packet, bytes};
  struct msghdr message = {.msg_iov = &vector, .msg_iovlen = 1};
  ssize_t sent = pi_domain_message(channel, &message, 0);
  if (sent != (ssize_t)bytes) {
    error = sent < 0 ? errno : EIO;
    goto done;
  }
  char control[CMSG_SPACE(sizeof(int))];
  vector.iov_len = sizeof(*packet);
  message.msg_control = control;
  message.msg_controllen = sizeof(control);
  ssize_t received = pi_domain_message(channel, &message, 1);
  if (received < 0) {
    error = errno;
    goto done;
  }
  int descriptor = -1;
  unsigned descriptors = 0;
  for (struct cmsghdr *item = CMSG_FIRSTHDR(&message); item; item = CMSG_NXTHDR(&message, item))
    if (item->cmsg_level == SOL_SOCKET && item->cmsg_type == SCM_RIGHTS &&
        item->cmsg_len >= CMSG_LEN(0))
      for (size_t offset = 0; offset + sizeof(int) <= item->cmsg_len - CMSG_LEN(0);
           offset += sizeof(int)) {
        int current;
        memcpy(&current, CMSG_DATA(item) + offset, sizeof(current));
        if (descriptors++)
          close(current);
        else
          descriptor = current;
      }
  if (received < 16 || packet->count > PI_DOMAIN_VALUES ||
      received != (ssize_t)(16 + packet->count * sizeof(*packet->values)) ||
      message.msg_flags & MSG_CTRUNC || descriptors > 1)
    error = EPROTO;
  else if (packet->operation == (unsigned)-1)
    error = packet->domain && packet->domain < 4096 ? (int)packet->domain : EPROTO;
  else if (packet->operation != operation)
    error = EPROTO;
  else if (operation == PI_DOMAIN_TRACE || operation == PI_DOMAIN_NOTIFY) {
    if (descriptor < 0 || packet->count != 1)
      error = EPROTO;
    else
      packet->values[0] = descriptor;
  } else if (descriptor >= 0)
    error = EPROTO;
  if (error && descriptor >= 0)
    close(descriptor);
done:
  if (error) {
    errno = error;
    return -1;
  }
  return 0;
}

static inline int pi_domain_exchange(const char *socket_path, struct pi_domain_packet *packet) {
  if (packet->count > PI_DOMAIN_VALUES) {
    errno = EINVAL;
    return -1;
  }
  int channel = pi_domain_connect(socket_path);
  if (channel < 0)
    return -1;
  int rc = pi_domain_exchange_fd(channel, packet);
  int saved = errno;
  close(channel);
  if (rc)
    errno = saved;
  return rc;
}
#endif

#endif
