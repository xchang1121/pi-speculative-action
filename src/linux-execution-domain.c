#define _GNU_SOURCE
#include "linux-execution-domain.h"

#define PI_ENTRY_OPERATIONS(X) X(mkdir) X(mknod) X(rmdir) X(unlink) X(symlink)
#define PI_INODE_ENTRY_OPERATIONS(X) X(create) X(mkdir) X(mknod) X(symlink) X(unlink) X(rmdir)
#define PI_INODE_OPERATIONS(X) X(setattr) X(setxattr) X(removexattr) X(set_acl) X(remove_acl)

struct unknown_key { unsigned long long owner, number, tid, started, image; };

/* A collision can invalidate another observation. It must never erase a write
 * or share the namespace-wide mount clock with ordinary inode traffic. */
#define MOUNT_BUCKETS 256
static inline __attribute__((always_inline)) unsigned version_bucket(struct pi_domain_record key, unsigned long long memfd_device) {
  if ((key.type & 0xfULL) == 4ULL) {
    unsigned long long eh =
        key.first * 0x9e3779b97f4a7c15ULL ^ key.second * 0xbf58476d1ce4e5b9ULL ^ (key.type & ~0xfULL);
    eh = (eh ^ (eh >> 30)) * 0x94d049bb133111ebULL;
    eh ^= eh >> 31;
    return 2 * PI_DOMAIN_RECORDS + 2 * MOUNT_BUCKETS + (unsigned)(eh % PI_DOMAIN_RECORDS);
  }
  unsigned long long h = key.first * 0x9e3779b97f4a7c15ULL + key.second + (key.type >> 32);
  h = (h ^ (h >> 30)) * 0xbf58476d1ce4e5b9ULL;
  h ^= h >> 32;
  if (key.type == 1)
    return (key.first == memfd_device ? PI_DOMAIN_RECORDS : 0) + h % PI_DOMAIN_RECORDS;
  return 2 * PI_DOMAIN_RECORDS + ((key.type & 3) - 2) * MOUNT_BUCKETS + h % MOUNT_BUCKETS;
}

#ifdef PI_BPF_OBJECT
#include <linux/bpf.h>

#include <asm/ioctls.h>
#include <asm/prctl.h>
#include <asm/unistd.h>
#include <bpf/bpf_core_read.h>
#include <bpf/bpf_helpers.h>
#include <linux/errno.h>
#include <linux/fs.h>
#include <linux/futex.h>
#include <linux/mman.h>
#include <linux/utsname.h>

#define LINUX_STDERR_FD 2
#define LINUX_F_SETFD 2
#define LINUX_F_DUPFD_CLOEXEC 1030
#define LINUX_MAP_SHARED 1
#define LINUX_PROT_WRITE 2
#define FUTEX_KEY_OFFSET_MASK 3
#define FUTEX_KEY_INODE 1
#define FUTEX_KEY_MMSHARED 2
#define PI_DOMAIN_SHARED_INODES 16
#define PI_OWNED_INODE_CAP 4096
#define PI_SHARED_INODE_DOMAINS 1024

struct pt_regs {
  unsigned long orig_ax;
  unsigned long di;
  unsigned long si;
  unsigned long dx;
  unsigned long cx;
  unsigned long r10;
  unsigned long r8;
  unsigned long r9;
} __attribute__((preserve_access_index));
struct super_block {
  unsigned int s_dev;
  unsigned long s_magic;
} __attribute__((preserve_access_index));
struct atomic_t {
  int counter;
} __attribute__((preserve_access_index));
struct atomic64_t {
  long counter;
} __attribute__((preserve_access_index));
struct rw_semaphore {
  struct atomic64_t count;
} __attribute__((preserve_access_index));
struct address_space {
  struct atomic_t i_mmap_writable;
} __attribute__((preserve_access_index));
struct inode {
  unsigned short i_mode;
  unsigned int i_flags;
  unsigned long i_ino;
  struct super_block *i_sb;
  unsigned int i_rdev;
  struct atomic_t i_writecount;
  struct atomic_t i_dio_count;
  struct address_space *i_mapping;
  struct rw_semaphore i_rwsem;
  struct atomic64_t i_sequence;
} __attribute__((preserve_access_index));
struct hlist_bl_node {
  void *next;
  void *pprev;
} __attribute__((preserve_access_index));
struct qstr {
  union {
    struct {
      unsigned int hash;
      unsigned int len;
    };
    unsigned long long hash_len;
  };
  const unsigned char *name;
} __attribute__((preserve_access_index));
struct dentry {
  struct hlist_bl_node d_hash;
  struct dentry *d_parent;
  struct qstr d_name;
  struct inode *d_inode;
} __attribute__((preserve_access_index));
struct path {
  void *mnt;
  struct dentry *dentry;
} __attribute__((preserve_access_index));
struct vfsmount {
  struct dentry *mnt_root;
} __attribute__((preserve_access_index));
struct mount {
  struct mount *mnt_parent;
  struct dentry *mnt_mountpoint;
  struct vfsmount mnt;
} __attribute__((preserve_access_index));
struct file {
  struct path f_path;
  struct inode *f_inode;
  void *private_data;
  unsigned int f_flags;
} __attribute__((preserve_access_index));
struct vm_area_struct {
  unsigned long vm_flags;
  struct file *vm_file;
} __attribute__((preserve_access_index));
struct sock_common {
  unsigned short skc_num;
} __attribute__((preserve_access_index));
struct sock {
  struct sock_common __sk_common;
} __attribute__((preserve_access_index));
struct socket {
  struct sock *sk;
} __attribute__((preserve_access_index));
struct ns_common {
  unsigned int inum;
} __attribute__((preserve_access_index));
struct mnt_namespace {
  struct ns_common ns;
} __attribute__((preserve_access_index));
struct nsproxy {
  struct mnt_namespace *mnt_ns;
} __attribute__((preserve_access_index));
struct fdtable {
  unsigned int max_fds;
  struct file **fd;
} __attribute__((preserve_access_index));
struct files_struct {
  struct fdtable *fdt;
} __attribute__((preserve_access_index));
struct pid_namespace {
  struct ns_common ns;
} __attribute__((preserve_access_index));
struct upid {
  int nr;
  struct pid_namespace *ns;
} __attribute__((preserve_access_index));
struct pid {
  unsigned int level;
  struct upid numbers[1];
} __attribute__((preserve_access_index));
struct fs_struct {
  int umask;
  struct path root;
  struct path pwd;
} __attribute__((preserve_access_index));
struct mm_struct {
  unsigned long arg_start;
  unsigned long arg_end;
  unsigned long env_start;
  unsigned long env_end;
} __attribute__((preserve_access_index));
struct pi_kuid_t { unsigned int val; } __attribute__((preserve_access_index));
typedef struct { unsigned long long val; } pi_kernel_cap_t;
struct group_info {
  int ngroups;
  struct pi_kuid_t gid[1];
} __attribute__((preserve_access_index));
struct cred {
  struct pi_kuid_t uid, gid, suid, sgid, euid, egid, fsuid, fsgid;
  pi_kernel_cap_t cap_inheritable, cap_permitted, cap_effective, cap_ambient;
  struct group_info *group_info;
} __attribute__((preserve_access_index));
struct pi_sigset_t { unsigned long sig[1]; } __attribute__((preserve_access_index));
struct sigaction { void *sa_handler; } __attribute__((preserve_access_index));
struct k_sigaction { struct sigaction sa; } __attribute__((preserve_access_index));
struct sighand_struct { struct k_sigaction action[64]; } __attribute__((preserve_access_index));
struct pi_rlimit { unsigned long rlim_cur, rlim_max; } __attribute__((preserve_access_index));
struct signal_struct { struct pi_rlimit rlim[16]; } __attribute__((preserve_access_index));
struct pi_cpumask { unsigned long bits[16]; } __attribute__((preserve_access_index));
struct pi_nodemask { unsigned long bits[8]; } __attribute__((preserve_access_index));
struct task_struct {
  struct pid *thread_pid;
  struct files_struct *files;
  struct fs_struct *fs;
  struct mm_struct *mm;
  const struct cred *cred;
  struct signal_struct *signal;
  struct sighand_struct *sighand;
  struct pi_sigset_t blocked;
  int static_prio;
  unsigned int policy;
  unsigned int rt_priority;
  unsigned int sched_reset_on_fork : 1;
  struct pi_cpumask cpus_mask;
  const void *cpus_ptr;
  struct pi_nodemask mems_allowed;
  int tgid;
  int exit_code;
  unsigned long long self_exec_id;
  struct nsproxy *nsproxy;
  struct task_struct *group_leader;
  struct task_struct *real_parent;
  unsigned long long start_boottime;
  int pid;
} __attribute__((preserve_access_index));
struct {
  __uint(type, BPF_MAP_TYPE_HASH);
  __uint(max_entries, PI_DOMAIN_LIMIT);
  __type(key, __u64);
  __type(value, struct pi_domain_state);
} domains SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_HASH);
  __uint(max_entries, PI_DOMAIN_LIMIT);
  __type(key, __u64);
  __type(value, __u64);
} membership SEC(".maps");
/* Sparse evidence tables retain their full capacity without allocating every
 * unused value at startup. Any allocation failure still marks proof loss. */
#define PI_SLOT_ASYNC_ONLY 1U
#define PI_SLOT_ATIME_ONLY 2U
#define PI_SLOT_BINDING 4U
#define PI_WATCH_UNKNOWN_IOCTL 2U
#define PI_WATCH_ATIME_ONLY 128U
#define LINUX_S_ATIME 1U
#define LINUX_S_ENCRYPTED (1U << 14)
#define LINUX_S_CASEFOLD (1U << 15)
#define PI_ENTRY_NAME_MAX 255U
struct pending_write {
  struct pi_domain_record objects[PI_DOMAIN_PENDING_OBJECTS];
  unsigned char slot_flags[PI_DOMAIN_PENDING_OBJECTS];
  unsigned asynchronous;
  unsigned mount_paths;
  struct pi_domain_record mount_key;
};
struct {
  __uint(type, BPF_MAP_TYPE_HASH);
  __uint(max_entries, PI_DOMAIN_INFLIGHT_RECORDS);
  __type(key, __u64);
  __type(value, struct pending_write);
} writing SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_ARRAY);
  __uint(max_entries, 1);
  __type(key, __u32);
  __type(value, struct pending_write);
} empty_pending SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_HASH);
  __uint(map_flags, BPF_F_NO_PREALLOC);
  __uint(max_entries, PI_DOMAIN_VERSION_RECORDS);
  __type(key, struct pi_domain_record);
  __type(value, struct pi_object_version);
} versions SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_HASH);
  __uint(map_flags, BPF_F_NO_PREALLOC);
  __uint(max_entries, PI_DOMAIN_RECORDS);
  __type(key, struct pi_domain_record);
  __type(value, struct pi_object_version);
} mount_versions SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_ARRAY);
  __uint(max_entries, 3 * PI_DOMAIN_RECORDS + 2 * MOUNT_BUCKETS);
  __type(key, __u32);
  __type(value, struct pi_object_version);
} overflow_versions SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_HASH);
  __uint(map_flags, BPF_F_NO_PREALLOC);
  __uint(max_entries, PI_DOMAIN_VERSION_RECORDS);
  __type(key, struct pi_domain_record);
  __type(value, struct pi_object_version);
} entry_versions SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
  __uint(max_entries, 1);
  __type(key, __u32);
  __type(value, unsigned char[256]);
} entry_name_scratch SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_ARRAY);
  __uint(max_entries, 1);
  __type(key, __u32);
  __type(value, struct pi_version_clock);
} clock SEC(".maps");

struct {
  __uint(type, BPF_MAP_TYPE_ARRAY);
  __uint(max_entries, 1);
  __type(key, __u32);
  __type(value, __u64);
} file_sequence SEC(".maps");

static __u64 next_file(void) {
  __u32 zero = 0;
  __u64 *sequence = bpf_map_lookup_elem(&file_sequence, &zero);
  return sequence ? __sync_fetch_and_add(sequence, 1) + 1 : 0;
}
static struct pi_domain_state *current_domain(__u64 *owner) {
  __u64 cgroup = bpf_get_current_cgroup_id();
  __u64 *value = bpf_map_lookup_elem(&membership, &cgroup);
  if (!value)
    return 0;
  *owner = *value;
  return bpf_map_lookup_elem(&domains, value);
}
struct metadata_call {
  __u64 owner;
  __u64 task;
  __u64 id;
  __u64 arguments[6];
  __u32 number;
  __u32 secure;
  __u32 layout;
  __u32 output;
  __u32 resolved;
  __u32 pad;
};
struct {
  __uint(type, BPF_MAP_TYPE_HASH);
  __uint(max_entries, PI_DOMAIN_INFLIGHT_RECORDS);
  __type(key, __u32);
  __type(value, struct metadata_call);
} metadata_calls SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_LRU_HASH);
  __uint(max_entries, PI_DOMAIN_RECORDS);
  __type(key, __u64);
  __type(value, __u32);
} exec_tids SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_RINGBUF);
  __uint(max_entries, PI_DOMAIN_RING_BYTES);
} metadata_events SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
  __uint(max_entries, 1);
  __type(key, __u32);
  __type(value, struct pi_domain_event);
} metadata_scratch SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_HASH);
  __uint(max_entries, PI_DOMAIN_VERSION_RECORDS);
  __uint(map_flags, BPF_F_NO_PREALLOC);
  __type(key, struct pi_stat_proj_key);
  __type(value, struct pi_stat_proj_val);
} stat_projections SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_HASH);
  __uint(max_entries, PI_DOMAIN_LIMIT * 16);
  __uint(map_flags, BPF_F_NO_PREALLOC);
  __type(key, struct pi_dev_proj_key);
  __type(value, __u64);
} dev_projections SEC(".maps");

struct pi_linux_stat {
  __u64 st_dev;
  __u64 st_ino;
  __u64 st_nlink;
  __u32 st_mode;
  __u32 st_uid;
  __u32 st_gid;
  __u32 __pad0;
  __u64 st_rdev;
  __s64 st_size;
  __s64 st_blksize;
  __s64 st_blocks;
  __s64 st_atime_sec;
  __s64 st_atime_nsec;
  __s64 st_mtime_sec;
  __s64 st_mtime_nsec;
  __s64 st_ctime_sec;
  __s64 st_ctime_nsec;
  __s64 __unused[3];
};
struct pi_linux_statx_ts {
  __s64 tv_sec;
  __u32 tv_nsec;
  __s32 __reserved;
};
struct pi_linux_statx {
  __u32 stx_mask;
  __u32 stx_blksize;
  __u64 stx_attributes;
  __u32 stx_nlink;
  __u32 stx_uid;
  __u32 stx_gid;
  __u16 stx_mode;
  __u16 __spare0;
  __u64 stx_ino;
  __u64 stx_size;
  __u64 stx_blocks;
  __u64 stx_attributes_mask;
  struct pi_linux_statx_ts stx_atime;
  struct pi_linux_statx_ts stx_btime;
  struct pi_linux_statx_ts stx_ctime;
  struct pi_linux_statx_ts stx_mtime;
  __u32 stx_rdev_major;
  __u32 stx_rdev_minor;
  __u32 stx_dev_major;
  __u32 stx_dev_minor;
};

static __always_inline __u64 pi_pack_dev(__u32 maj, __u32 min) {
  return (((__u64)maj & 0xfffULL) << 8) | ((__u64)min & 0xffULL) |
         (((__u64)min & ~0xffULL) << 12) | (((__u64)maj & ~0xfffULL) << 32);
}
static __always_inline __u32 pi_dev_major(__u64 dev) {
  return (__u32)(((dev >> 8) & 0xfffULL) | ((dev >> 32) & ~0xfffULL));
}
static __always_inline __u32 pi_dev_minor(__u64 dev) {
  return (__u32)((dev & 0xffULL) | ((dev >> 12) & ~0xffULL));
}
struct pi_stat_fields {
  __u64 dev, ino, nlink, rdev, size, blksize, blocks;
  __u32 mode, uid, gid;
  __s64 atime_sec, mtime_sec, ctime_sec;
  __u32 atime_nsec, mtime_nsec, ctime_nsec;
};
static __always_inline int apply_stat_projection(__u64 owner, struct pi_stat_fields *f) {
  struct pi_stat_proj_key skey = {.owner = owner, .dev = f->dev, .ino = f->ino};
  struct pi_stat_proj_val *p = bpf_map_lookup_elem(&stat_projections, &skey);
  if (p) {
    __s64 atime_ns = f->atime_sec * 1000000000LL + (__s64)f->atime_nsec;
    __s64 mtime_ns = f->mtime_sec * 1000000000LL + (__s64)f->mtime_nsec;
    __s64 ctime_ns = f->ctime_sec * 1000000000LL + (__s64)f->ctime_nsec;
    int overlay_root_copyup =
        (p->atime_policy == 3 && mtime_ns == p->phys_mtime_ns &&
         f->mode == p->phys_mode && f->uid == p->phys_uid && f->gid == p->phys_gid);
    int unchanged = (overlay_root_copyup ||
                     (f->size == p->phys_size && mtime_ns == p->phys_mtime_ns &&
                      ctime_ns == p->phys_ctime_ns));
    int copied_access =
        unchanged && atime_ns > p->phys_atime_ns &&
        (p->atime_policy == 1 || p->atime_policy == 3 ||
         (p->atime_policy == 2 && p->src_atime_ns > p->src_mtime_ns &&
          p->src_atime_ns > p->src_ctime_ns &&
          (f->atime_sec - p->src_atime_sec) < 86400LL));
    __s64 links = (__s64)p->src_nlink + (__s64)f->nlink - (__s64)p->phys_nlink;
    if (links < 0)
      links = 0;
    f->dev = p->src_dev;
    f->ino = p->src_ino;
    if (f->mode == p->phys_mode)
      f->mode = p->src_mode;
    f->nlink = (__u64)links;
    if (f->uid == p->phys_uid)
      f->uid = p->src_uid;
    if (f->gid == p->phys_gid)
      f->gid = p->src_gid;
    if (f->rdev == p->phys_rdev)
      f->rdev = p->src_rdev;
    if (f->size == p->phys_size || overlay_root_copyup)
      f->size = p->src_size;
    if (f->blksize == p->phys_blksize)
      f->blksize = p->src_blksize;
    if ((f->blocks == p->phys_blocks || overlay_root_copyup) && unchanged)
      f->blocks = p->src_blocks;
    if (atime_ns == p->phys_atime_ns || copied_access ||
        (unchanged && atime_ns < p->phys_atime_ns)) {
      f->atime_sec = p->src_atime_sec;
      f->atime_nsec = p->src_atime_nsec;
    }
    if (mtime_ns == p->phys_mtime_ns) {
      f->mtime_sec = p->src_mtime_sec;
      f->mtime_nsec = p->src_mtime_nsec;
    }
    if (ctime_ns == p->phys_ctime_ns || overlay_root_copyup) {
      f->ctime_sec = p->src_ctime_sec;
      f->ctime_nsec = p->src_ctime_nsec;
    }
    return 1;
  }
  struct pi_dev_proj_key dkey = {.owner = owner, .dev = f->dev};
  __u64 *host_dev = bpf_map_lookup_elem(&dev_projections, &dkey);
  if (host_dev && *host_dev != f->dev) {
    f->dev = *host_dev;
    return 1;
  }
  return 0;
}
static __always_inline long project_stat_result(__u64 owner, unsigned long number,
                                                unsigned char *bytes, void *user_addr) {
  struct pi_stat_fields f = {};
  if (number == __NR_statx) {
    struct pi_linux_statx *sx = (struct pi_linux_statx *)bytes;
    f.dev = pi_pack_dev(sx->stx_dev_major, sx->stx_dev_minor);
    f.ino = sx->stx_ino;
    f.nlink = sx->stx_nlink;
    f.mode = sx->stx_mode;
    f.uid = sx->stx_uid;
    f.gid = sx->stx_gid;
    f.rdev = pi_pack_dev(sx->stx_rdev_major, sx->stx_rdev_minor);
    f.size = sx->stx_size;
    f.blksize = sx->stx_blksize;
    f.blocks = sx->stx_blocks;
    f.atime_sec = sx->stx_atime.tv_sec;
    f.atime_nsec = sx->stx_atime.tv_nsec;
    f.mtime_sec = sx->stx_mtime.tv_sec;
    f.mtime_nsec = sx->stx_mtime.tv_nsec;
    f.ctime_sec = sx->stx_ctime.tv_sec;
    f.ctime_nsec = sx->stx_ctime.tv_nsec;
    if (!apply_stat_projection(owner, &f))
      return 0;
    sx->stx_dev_major = pi_dev_major(f.dev);
    sx->stx_dev_minor = pi_dev_minor(f.dev);
    sx->stx_ino = f.ino;
    sx->stx_nlink = (__u32)f.nlink;
    sx->stx_mode = (__u16)f.mode;
    sx->stx_uid = f.uid;
    sx->stx_gid = f.gid;
    sx->stx_rdev_major = pi_dev_major(f.rdev);
    sx->stx_rdev_minor = pi_dev_minor(f.rdev);
    sx->stx_size = f.size;
    sx->stx_blksize = (__u32)f.blksize;
    sx->stx_blocks = f.blocks;
    sx->stx_atime.tv_sec = f.atime_sec;
    sx->stx_atime.tv_nsec = f.atime_nsec;
    sx->stx_mtime.tv_sec = f.mtime_sec;
    sx->stx_mtime.tv_nsec = f.mtime_nsec;
    sx->stx_ctime.tv_sec = f.ctime_sec;
    sx->stx_ctime.tv_nsec = f.ctime_nsec;
    return bpf_probe_write_user(user_addr, bytes, sizeof(*sx));
  }
  struct pi_linux_stat *s = (struct pi_linux_stat *)bytes;
  f.dev = s->st_dev;
  f.ino = s->st_ino;
  f.nlink = s->st_nlink;
  f.mode = s->st_mode;
  f.uid = s->st_uid;
  f.gid = s->st_gid;
  f.rdev = s->st_rdev;
  f.size = (__u64)s->st_size;
  f.blksize = (__u64)s->st_blksize;
  f.blocks = (__u64)s->st_blocks;
  f.atime_sec = s->st_atime_sec;
  f.atime_nsec = (__u32)s->st_atime_nsec;
  f.mtime_sec = s->st_mtime_sec;
  f.mtime_nsec = (__u32)s->st_mtime_nsec;
  f.ctime_sec = s->st_ctime_sec;
  f.ctime_nsec = (__u32)s->st_ctime_nsec;
  if (!apply_stat_projection(owner, &f))
    return 0;
  s->st_dev = f.dev;
  s->st_ino = f.ino;
  s->st_nlink = f.nlink;
  s->st_mode = f.mode;
  s->st_uid = f.uid;
  s->st_gid = f.gid;
  s->st_rdev = f.rdev;
  s->st_size = (__s64)f.size;
  s->st_blksize = (__s64)f.blksize;
  s->st_blocks = (__s64)f.blocks;
  s->st_atime_sec = f.atime_sec;
  s->st_atime_nsec = (__s64)f.atime_nsec;
  s->st_mtime_sec = f.mtime_sec;
  s->st_mtime_nsec = (__s64)f.mtime_nsec;
  s->st_ctime_sec = f.ctime_sec;
  s->st_ctime_nsec = (__s64)f.ctime_nsec;
  return bpf_probe_write_user(user_addr, bytes, sizeof(*s));
}
struct linux_binprm {
  const char *filename;
  struct file *file;
} __attribute__((preserve_access_index));

static struct pi_domain_state *metadata_state(__u64 *owner) {
  struct pi_domain_state *state = current_domain(owner);
  return state && state->recording ? state : 0;
}
static __u64 metadata_task(struct pi_domain_state *state) {
  struct bpf_pidns_info process;
  if (bpf_get_ns_current_pid_tgid(state->namespace_device, state->namespace_inode, &process,
                                  sizeof(process))) {
    __sync_fetch_and_or(&state->metadata_lost, 1);
    return 0;
  }
  return ((__u64)process.tgid << 32) | process.pid;
}
static struct pi_domain_event *metadata_begin(__u64 owner, __u64 id, __u64 kind,
                                              struct pi_domain_state *state) {
  __u32 zero = 0;
  struct pi_domain_event *event = bpf_map_lookup_elem(&metadata_scratch, &zero);
  if (!event) {
    __sync_fetch_and_or(&state->metadata_lost, 2);
    return 0;
  }
  event->owner = owner;
  event->id = id;
  event->kind = kind;
  event->time = bpf_ktime_get_ns();
  event->task = metadata_task(state);
  event->size = 0;
  event->error = 0;
  return event;
}
static void metadata_emit(struct pi_domain_event *event, struct pi_domain_state *state) {
  if (event->error)
    event->size = 0;
  __u64 sequence = state->metadata_records;
  long flags = (sequence & (PI_DOMAIN_RING_WAKEUP_BATCH - 1)) == (PI_DOMAIN_RING_WAKEUP_BATCH - 1)
                   ? BPF_RB_FORCE_WAKEUP
                   : BPF_RB_NO_WAKEUP;
  if (event->size > sizeof(event->bytes) ||
      bpf_ringbuf_output(&metadata_events, event, 48 + event->size, flags))
    __sync_fetch_and_or(&state->metadata_lost, 4);
  else
    __sync_fetch_and_add(&state->metadata_records, 1);
}
static int metadata_number(unsigned long number) {
  return number == __NR_stat || number == __NR_lstat || number == __NR_fstat ||
         number == __NR_newfstatat || number == __NR_statx;
}
static __always_inline struct pi_event_file event_inode(struct inode *inode) {
  struct pi_event_file result = {};
  if (inode) {
    result.inode = BPF_CORE_READ(inode, i_ino);
    result.device = BPF_CORE_READ(inode, i_sb, s_dev);
    result.mode = BPF_CORE_READ(inode, i_mode);
  }
  return result;
}
static __always_inline struct pi_event_file event_file(struct file *file) {
  struct pi_event_file result = file ? event_inode(BPF_CORE_READ(file, f_inode)) : (struct pi_event_file){};
  if (file)
    result.flags = BPF_CORE_READ(file, f_flags);
  return result;
}

static __always_inline struct file *task_fd(unsigned fd) {
  struct task_struct *task = (void *)bpf_get_current_task_btf();
  struct fdtable *table = BPF_CORE_READ(task, files, fdt);
  if (!table || fd >= BPF_CORE_READ(table, max_fds))
    return 0;
  struct file **files = BPF_CORE_READ(table, fd);
  struct file *file = 0;
  bpf_probe_read_kernel(&file, sizeof(file), &files[fd]);
  return file;
}

/* A zero task key interns the number once per domain. Each task image that
 * uses it gets one reference, even when a launcher or sibling saw it first. */
struct {
  __uint(type, BPF_MAP_TYPE_HASH);
  __uint(max_entries, PI_DOMAIN_INFLIGHT_RECORDS);
  __type(key, struct unknown_key);
  __type(value, __u64);
} unknown_calls SEC(".maps");

static __noinline void unsupported_syscall(struct pi_domain_state *state, __u64 owner, __u64 number) {
  struct task_struct *task = (void *)bpf_get_current_task_btf();
  struct unknown_key key = {owner, number, bpf_get_current_pid_tgid(),
                            BPF_CORE_READ(task, start_boottime), BPF_CORE_READ(task, self_exec_id)};
  if (bpf_map_lookup_elem(&unknown_calls, &key))
    return;
  struct unknown_key domain = {owner, number};
  __u64 *known = bpf_map_lookup_elem(&unknown_calls, &domain);
  __u64 id = 0;
  unsigned kind = PI_UNSUPPORTED_USE;
  if (!known) {
    id = next_file();
    if (!id)
      goto lost;
    long error = bpf_map_update_elem(&unknown_calls, &domain, &id, BPF_NOEXIST);
    if (!error)
      kind = PI_UNSUPPORTED_SYSCALL;
    else if (error != -EEXIST || !(known = bpf_map_lookup_elem(&unknown_calls, &domain)))
      goto lost;
  }
  if (known)
    id = *known;
  if (bpf_map_update_elem(&unknown_calls, &key, &id, BPF_NOEXIST))
    goto lost;
  struct pi_domain_event *event = metadata_begin(owner, id, kind, state);
  if (event) {
    if (kind == PI_UNSUPPORTED_SYSCALL) {
      __builtin_memcpy(event->bytes, &number, sizeof(number));
      event->size = sizeof(number);
    }
    metadata_emit(event, state);
  }
  return;
lost:
  __sync_fetch_and_or(&state->metadata_lost, 1024);
}

struct fd_use_key {
  __u64 owner, task_birth, image, file, inode;
  __u32 fd, write;
};
struct {
  __uint(type, BPF_MAP_TYPE_LRU_HASH);
  __uint(max_entries, PI_DOMAIN_RECORDS);
  __type(key, struct fd_use_key);
  __type(value, __u32);
} descriptor_uses SEC(".maps");
struct fd_use {
  struct fd_use_key key;
  struct pi_event_file image;
};
struct {
  __uint(type, BPF_MAP_TYPE_HASH);
  __uint(max_entries, PI_DOMAIN_INFLIGHT_RECORDS);
  __type(key, __u64);
  __type(value, struct fd_use);
} pending_uses SEC(".maps");
struct stream_key { __u64 owner, inode; __u32 device, pad; };
struct {
  __uint(type, BPF_MAP_TYPE_LRU_HASH);
  __uint(max_entries, PI_DOMAIN_RECORDS);
  __type(key, struct stream_key);
  __type(value, __u32);
} output_objects SEC(".maps");
static __noinline int stream_object(__u64 owner, struct file *file, int remember) {
  if (!file)
    return 0;
  struct pi_event_file image = event_file(file);
  unsigned mode = image.mode & 0170000;
  if (mode != 0010000 && mode != 0140000)
    return 0;
  struct stream_key key = {owner, image.inode, image.device, 0};
  if (remember) {
    __u32 one = 1;
    return !bpf_map_update_elem(&output_objects, &key, &one, BPF_ANY);
  }
  return bpf_map_lookup_elem(&output_objects, &key) != 0;
}
static __noinline void descriptor_use(struct pi_domain_state *state, __u64 owner, struct file *file,
                                       unsigned fd, unsigned write) {
  if (!file)
    return;
  struct task_struct *task = (void *)bpf_get_current_task_btf();
  struct pi_event_file image = event_file(file);
  struct fd_use_key key = {owner, BPF_CORE_READ(task, start_boottime), BPF_CORE_READ(task, self_exec_id),
                           (__u64)file, image.inode, fd, write};
  if (bpf_map_lookup_elem(&descriptor_uses, &key))
    return;
  __u64 tid = bpf_get_current_pid_tgid();
  struct fd_use use = {key, image};
  if (bpf_map_update_elem(&pending_uses, &tid, &use, BPF_ANY))
    __sync_fetch_and_or(&state->metadata_lost, 16);
}
static __noinline void finish_descriptor_use(struct pi_domain_state *state, __u64 owner, long result) {
  __u64 tid = bpf_get_current_pid_tgid();
  struct fd_use *use = bpf_map_lookup_elem(&pending_uses, &tid);
  if (!use || use->key.owner != owner)
    return;
  if (result >= 0 && (result || !use->key.write)) {
    __u32 one = 1;
    if (bpf_map_update_elem(&descriptor_uses, &use->key, &one, BPF_ANY))
      __sync_fetch_and_or(&state->metadata_lost, 16);
    struct pi_domain_event *event = metadata_begin(owner, next_file(), PI_FD_USE, state);
    if (event) {
      struct { struct pi_event_file file; __u32 fd, write; } data = {use->image, use->key.fd, use->key.write};
      __builtin_memcpy(event->bytes, &data, sizeof(data));
      event->size = sizeof(data);
      metadata_emit(event, state);
    }
  }
  bpf_map_delete_elem(&pending_uses, &tid);
}

/* Positions are one-based; zero means that the operand is absent. Absolute
 * pathnames ignore their dirfd. The decoder retains both names for rename/link. */
#define PI_LAYOUT(path1, path2, fd1, fd2) (1U | (path1)<<4 | (path2)<<8 | (fd1)<<12 | (fd2)<<16)
static __always_inline unsigned descriptor_io(unsigned long nr) {
  switch (nr) {
  case __NR_read:
  case __NR_readv:
  case __NR_pread64:
  case __NR_preadv:
  case __NR_preadv2:
    return 1;
  case __NR_write:
  case __NR_writev:
  case __NR_pwrite64:
  case __NR_pwritev:
  case __NR_pwritev2:
    return 2;
  default:
    return 0;
  }
}
/* These calls need no entry record. PID queries have a separate return hook;
 * clock and random observations are already charged to every execution. */
static __always_inline int pure_syscall(unsigned long nr) {
  switch (nr) {
  case __NR_brk:
  case __NR_munmap:
  case __NR_mremap:
  case __NR_mprotect:
  case __NR_msync:
  case __NR_pkey_mprotect:
  case __NR_membarrier:
  case __NR_memfd_create:
  case __NR_poll:
  case __NR_ppoll:
  case __NR_select:
  case __NR_pselect6:
  case __NR_epoll_create:
  case __NR_epoll_create1:
  case __NR_epoll_ctl:
  case __NR_epoll_wait:
  case __NR_epoll_pwait:
  case __NR_epoll_pwait2:
  case __NR_eventfd:
  case __NR_eventfd2:
  case __NR_timerfd_create:
  case __NR_timerfd_settime:
  case __NR_timerfd_gettime:
  case __NR_signalfd:
  case __NR_signalfd4:
  case __NR_nanosleep:
  case __NR_clock_nanosleep:
  case __NR_clock_getres:
  case __NR_alarm:
  case __NR_getitimer:
  case __NR_setitimer:
  case __NR_timer_create:
  case __NR_timer_settime:
  case __NR_timer_gettime:
  case __NR_timer_getoverrun:
  case __NR_timer_delete:
  case __NR_pause:
  case __NR_rt_sigsuspend:
  case __NR_rt_sigpending:
  case __NR_rt_sigtimedwait:
  case __NR_restart_syscall:
  case __NR_getresuid:
  case __NR_getresgid:
#ifdef __NR_futex_waitv
  case __NR_futex_waitv:
#endif
  case __NR_exit:
  case __NR_exit_group:
  case __NR_set_tid_address:
  case __NR_set_robust_list:
  case __NR_rseq:
  case __NR_rt_sigaction:
  case __NR_rt_sigprocmask:
  case __NR_rt_sigreturn:
  case __NR_sigaltstack:
  case __NR_getpid:
  case __NR_gettid:
  case __NR_getppid:
  case __NR_getpgrp:
  case __NR_getpgid:
  case __NR_getsid:
  case __NR_clock_gettime:
  case __NR_gettimeofday:
  case __NR_time:
  case __NR_getrandom:
  case __NR_getcwd:
  case __NR_getuid:
  case __NR_geteuid:
  case __NR_getgid:
  case __NR_getegid:
  case __NR_getgroups:
  case __NR_umask:
  case __NR_sched_yield:
  case __NR_sched_get_priority_max:
  case __NR_sched_get_priority_min:
  case __NR_close:
  case __NR_close_range:
  case __NR_dup:
  case __NR_dup2:
  case __NR_dup3:
  case __NR_fork:
  case __NR_vfork:
    return 1;
  default:
    return 0;
  }
}
static __always_inline unsigned call_layout(unsigned long nr) {
  if (descriptor_io(nr))
    return PI_LAYOUT(0, 0, 1, 0);
  switch (nr) {
  case __NR_access:
  case __NR_chdir:
  case __NR_chmod:
  case __NR_chown:
  case __NR_lchown:
  case __NR_creat:
  case __NR_execve:
  case __NR_getxattr:
  case __NR_lgetxattr:
  case __NR_listxattr:
  case __NR_llistxattr:
  case __NR_mkdir:
  case __NR_mknod:
  case __NR_open:
  case __NR_readlink:
  case __NR_removexattr:
  case __NR_lremovexattr:
  case __NR_rmdir:
  case __NR_setxattr:
  case __NR_lsetxattr:
  case __NR_truncate:
  case __NR_unlink:
  case __NR_utime:
  case __NR_utimes:
  case __NR_stat:
  case __NR_lstat:
  case __NR_statfs:
    return PI_LAYOUT(1, 0, 0, 0);
  case __NR_rename:
  case __NR_link:
  case __NR_mount:
    return PI_LAYOUT(1, 2, 0, 0);
  case __NR_symlink:
    return PI_LAYOUT(2, 0, 0, 0);
  case __NR_openat:
  case __NR_openat2:
  case __NR_mkdirat:
  case __NR_mknodat:
  case __NR_unlinkat:
  case __NR_faccessat:
  case __NR_faccessat2:
  case __NR_fchmodat:
#ifdef __NR_fchmodat2
  case __NR_fchmodat2:
#endif
  case __NR_fchownat:
  case __NR_newfstatat:
  case __NR_readlinkat:
  case __NR_statx:
  case __NR_execveat:
  case __NR_utimensat:
  case __NR_futimesat:
    return PI_LAYOUT(2, 0, 1, 0);
  case __NR_renameat:
  case __NR_renameat2:
  case __NR_linkat:
    return PI_LAYOUT(2, 4, 1, 3);
  case __NR_symlinkat:
    return PI_LAYOUT(3, 0, 2, 0);
  case __NR_fchdir:
  case __NR_fstat:
  case __NR_fstatfs:
  case __NR_ftruncate:
  case __NR_fchmod:
  case __NR_fchown:
  case __NR_fallocate:
  case __NR_fadvise64:
  case __NR_fsync:
  case __NR_fdatasync:
  case __NR_fcntl:
  case __NR_flock:
  case __NR_ioctl:
  case __NR_fsetxattr:
  case __NR_fgetxattr:
  case __NR_flistxattr:
  case __NR_fremovexattr:
  case __NR_getdents:
  case __NR_getdents64:
  case __NR_lseek:
  case __NR_sendfile:
  case __NR_connect:
  case __NR_bind:
  case __NR_listen:
  case __NR_accept:
  case __NR_accept4:
  case __NR_shutdown:
  case __NR_sendto:
  case __NR_recvfrom:
  case __NR_sendmsg:
  case __NR_recvmsg:
  case __NR_sendmmsg:
  case __NR_recvmmsg:
  case __NR_getsockname:
  case __NR_getpeername:
  case __NR_setsockopt:
  case __NR_getsockopt:
  case __NR_vmsplice:
    return PI_LAYOUT(0, 0, 1, 0);
  case __NR_mmap:
    return PI_LAYOUT(0, 0, 5, 0);
  case __NR_copy_file_range:
  case __NR_splice:
    return PI_LAYOUT(0, 0, 1, 3);
  case __NR_tee:
    return PI_LAYOUT(0, 0, 1, 2);
  case __NR_pipe:
  case __NR_pipe2:
  case __NR_socket:
  case __NR_socketpair:
  case __NR_wait4:
  case __NR_waitid:
  case __NR_uname:
  case __NR_sysinfo:
  case __NR_getrusage:
  case __NR_sched_getparam:
  case __NR_sched_getscheduler:
  case __NR_sched_getaffinity:
  case __NR_prlimit64:
  case __NR_getrlimit:
  case __NR_setrlimit:
  case __NR_prctl:
  case __NR_capget:
  case __NR_capset:
  case __NR_unshare:
  case __NR_setns:
  case __NR_setuid:
  case __NR_setgid:
  case __NR_setreuid:
  case __NR_setregid:
  case __NR_setresuid:
  case __NR_setresgid:
  case __NR_setgroups:
  case __NR_setfsuid:
  case __NR_setfsgid:
  case __NR_open_tree:
  case __NR_fsopen:
  case __NR_fsconfig:
  case __NR_fsmount:
  case __NR_fspick:
  case __NR_mount_setattr:
  case __NR_seccomp:
  case __NR_ptrace:
  case __NR_process_vm_readv:
  case __NR_process_vm_writev:
  case __NR_io_uring_setup:
  case __NR_io_uring_enter:
  case __NR_io_uring_register:
  case __NR_io_setup:
  case __NR_io_submit:
  case __NR_open_by_handle_at:
  case __NR_name_to_handle_at:
  case __NR_personality:
  case __NR_bpf:
  case __NR_userfaultfd:
  case __NR_perf_event_open:
  case __NR_pivot_root:
  case __NR_chroot:
  case __NR_umount2:
  case __NR_move_mount:
  case __NR_swapon:
  case __NR_swapoff:
  case __NR_reboot:
  case __NR_sethostname:
  case __NR_setdomainname:
  case __NR_kexec_load:
  case __NR_init_module:
  case __NR_finit_module:
  case __NR_delete_module:
  case __NR_keyctl:
  case __NR_add_key:
  case __NR_request_key:
  case __NR_quotactl:
  case __NR_acct:
  case __NR_lookup_dcookie:
  case __NR_msgget:
  case __NR_msgsnd:
  case __NR_msgrcv:
  case __NR_msgctl:
  case __NR_semget:
  case __NR_semctl:
  case __NR_semop:
  case __NR_semtimedop:
  case __NR_shmat:
  case __NR_shmget:
  case __NR_shmdt:
  case __NR_shmctl:
  case __NR_mq_open:
  case __NR_mq_timedsend:
  case __NR_mq_timedreceive:
  case __NR_kill:
  case __NR_tkill:
  case __NR_tgkill:
  case __NR_pidfd_open:
  case __NR_pidfd_getfd:
  case __NR_pidfd_send_signal:
  case __NR_clone:
  case __NR_clone3:
    return PI_LAYOUT(0, 0, 0, 0);
  default:
    return 0;
  }
}

static __always_inline unsigned long operand(const struct metadata_call *call, unsigned pos) {
  return pos && pos <= 6 ? call->arguments[(pos - 1) & 7] : 0;
}
static __always_inline void execution_path(__u64 owner, const struct metadata_call *call,
                                           struct pi_domain_state *state, unsigned pos, unsigned kind) {
  if (!pos)
    return;
  struct pi_domain_event *event = metadata_begin(owner, call->id, kind, state);
  if (!event)
    return;
  const void *user = (void *)operand(call, pos);
  if (user) {
    long n = bpf_probe_read_user_str(event->bytes, sizeof(event->bytes), user);
    if (n <= 0 || n >= (long)sizeof(event->bytes))
      event->error = n < 0 ? n : -36;
    else
      event->size = n;
  }
  metadata_emit(event, state);
}

/* getname may fault in a pathname after the entry tracepoint. Use the same
 * kernel-owned copy that pathname lookup consumed, including failed lookups. */
struct filename {
  const char *name;
  const char *uptr;
} __attribute__((preserve_access_index));
SEC("fentry/putname")
int execution_filename(unsigned long long *context) {
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (!state)
    return 0;
  __u32 pid = (__u32)metadata_task(state);
  struct metadata_call *call = bpf_map_lookup_elem(&metadata_calls, &pid);
  if (!call || call->owner != owner || call->task != (__u64)bpf_get_current_task_btf())
    return 0;
  struct filename *file = (void *)context[0];
  unsigned long user = (unsigned long)BPF_CORE_READ(file, uptr);
  if (!user)
    return 0;
  for (int i = 0; i < 2; i++) {
    unsigned pos = (call->layout >> (4 + i * 4)) & 15;
    if (!pos || operand(call, pos) != user)
      continue;
    struct pi_domain_event *event = metadata_begin(owner, call->id, PI_PATH + i, state);
    if (!event)
      break;
    long n = bpf_probe_read_kernel_str(event->bytes, sizeof(event->bytes), BPF_CORE_READ(file, name));
    if (n <= 0 || n >= (long)sizeof(event->bytes))
      event->error = n < 0 ? n : -36;
    else
      event->size = n;
    metadata_emit(event, state);
  }
  return 0;
}

/* An unflagged pthread join can still use an mm-local key. Check the key the
 * kernel actually resolved; an inode-backed key can wait on another process
 * unless the backing inode was created inside this domain and never opened outside it. */
struct domain_shared_inodes {
  __u64 inodes[PI_DOMAIN_SHARED_INODES];
  __u32 next;
  __u32 reserved;
};
struct {
  __uint(type, BPF_MAP_TYPE_LRU_HASH);
  __uint(max_entries, PI_OWNED_INODE_CAP);
  __type(key, __u64);
  __type(value, __u64);
} owned_inodes SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_LRU_HASH);
  __uint(max_entries, PI_OWNED_INODE_CAP);
  __type(key, __u64);
  __type(value, __u64);
} owned_futex_seqs SEC(".maps");
struct {
  __uint(type, BPF_MAP_TYPE_LRU_HASH);
  __uint(max_entries, PI_SHARED_INODE_DOMAINS);
  __type(key, __u64);
  __type(value, struct domain_shared_inodes);
} domain_shared_inodes SEC(".maps");

static __always_inline void revoke_owned_inode(struct inode *inode, __u64 cur_owner) {
  if (!inode)
    return;
  __u64 ptr = (__u64)inode;
  __u64 *rec = bpf_map_lookup_elem(&owned_inodes, &ptr);
  if (!rec || (cur_owner && *rec == cur_owner))
    return;
  bpf_map_delete_elem(&owned_inodes, &ptr);
  if (bpf_core_field_exists(inode->i_sequence)) {
    __u64 seq = (__u64)BPF_CORE_READ(inode, i_sequence.counter);
    if (seq)
      bpf_map_delete_elem(&owned_futex_seqs, &seq);
  }
}

static __always_inline void record_domain_shared_inode(__u64 owner, __u64 ptr) {
  struct domain_shared_inodes *slots = bpf_map_lookup_elem(&domain_shared_inodes, &owner);
  if (!slots) {
    struct domain_shared_inodes fresh = {};
    fresh.inodes[0] = ptr;
    fresh.next = 1;
    bpf_map_update_elem(&domain_shared_inodes, &owner, &fresh, BPF_ANY);
    return;
  }
  for (unsigned i = 0; i < PI_DOMAIN_SHARED_INODES; i++) {
    if (slots->inodes[i] == ptr)
      return;
  }
  __u32 idx = slots->next % PI_DOMAIN_SHARED_INODES;
  slots->inodes[idx] = ptr;
  slots->next = (idx + 1) % PI_DOMAIN_SHARED_INODES;
}

union futex_key {
  struct { __u64 i_seq; } shared;
  struct { unsigned int offset; } both;
} __attribute__((preserve_access_index));
SEC("fexit/get_futex_key")
int observe_futex_key(unsigned long long *args) {
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (!state)
    return 0;
  struct pt_regs *registers = (void *)bpf_task_pt_regs(bpf_get_current_task_btf());
  if (BPF_CORE_READ(registers, orig_ax) != __NR_futex)
    return 0;
  union futex_key *key = (void *)args[2];
  unsigned offset;
  __u64 result;
  if (bpf_get_func_ret(args, &result) || (int)result ||
      BPF_CORE_READ_INTO(&offset, key, both.offset)) {
    unsupported_syscall(state, owner, __NR_futex);
    return 0;
  }
  unsigned kind = offset & FUTEX_KEY_OFFSET_MASK;
  if (kind == 0 || kind == FUTEX_KEY_MMSHARED)
    return 0;
  if (kind == FUTEX_KEY_INODE && bpf_core_field_exists(((struct inode *)0)->i_sequence)) {
    __u64 seq = 0;
    if (!BPF_CORE_READ_INTO(&seq, key, shared.i_seq) && seq) {
      __u64 *seq_owner = bpf_map_lookup_elem(&owned_futex_seqs, &seq);
      if (seq_owner && *seq_owner == owner)
        return 0;
      struct domain_shared_inodes *slots = bpf_map_lookup_elem(&domain_shared_inodes, &owner);
      if (slots) {
        for (unsigned i = 0; i < PI_DOMAIN_SHARED_INODES; i++) {
          __u64 ptr = slots->inodes[i];
          if (!ptr)
            continue;
          __u64 *ino_owner = bpf_map_lookup_elem(&owned_inodes, &ptr);
          if (!ino_owner || *ino_owner != owner)
            continue;
          __u64 ino_seq = (__u64)BPF_CORE_READ((struct inode *)ptr, i_sequence.counter);
          if (ino_seq == seq) {
            bpf_map_update_elem(&owned_futex_seqs, &seq, &owner, BPF_ANY);
            return 0;
          }
        }
      }
    }
  }
  unsupported_syscall(state, owner, __NR_futex);
  return 0;
}

static int metadata_enter(struct pt_regs *registers, unsigned secure) {
  unsigned long number = BPF_CORE_READ(registers, orig_ax);
  if (pure_syscall(number) ||
      (number == __NR_madvise && (int)BPF_CORE_READ(registers, dx) != MADV_REMOVE) ||
      (number == __NR_setpgid && !BPF_CORE_READ(registers, di) && !BPF_CORE_READ(registers, si)))
    return 0;
  if (number == __NR_arch_prctl) {
    int operation = BPF_CORE_READ(registers, di);
    if (operation == ARCH_SET_FS || operation == ARCH_GET_FS ||
        operation == ARCH_GET_CPUID || operation == 0x3001 /* ARCH_CET_STATUS */)
      return 0;
  }
  if (number == __NR_futex) {
    unsigned op = BPF_CORE_READ(registers, si) & FUTEX_CMD_MASK;
    if (op == FUTEX_WAIT || op == FUTEX_WAKE || op == FUTEX_WAIT_BITSET || op == FUTEX_WAKE_BITSET)
      return 0;
  }
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (!state)
    return 0;
  /* Normal, random and sequential fadvise affect only the open description's
   * read-ahead policy. Other advice can change the shared page cache. */
  unsigned layout = call_layout(number);
  if (!layout || (number == __NR_fadvise64 && BPF_CORE_READ(registers, r10) > 2)) {
    unsupported_syscall(state, owner, number);
    return 0;
  }
  __u32 pid = (__u32)metadata_task(state);
  __u64 task = (__u64)bpf_get_current_task_btf();
  struct metadata_call *previous = bpf_map_lookup_elem(&metadata_calls, &pid);
  if (previous && !secure && previous->secure && previous->task == task && previous->number == number)
    return 0;
  struct metadata_call call = {
    .owner = owner, .task = task, .number = number, .secure = secure, .layout = layout,
    .arguments = {BPF_CORE_READ(registers, di), BPF_CORE_READ(registers, si),
                  BPF_CORE_READ(registers, dx), BPF_CORE_READ(registers, r10),
                  BPF_CORE_READ(registers, r8), BPF_CORE_READ(registers, r9)}
  };
  if (number == __NR_mmap && (!(call.arguments[2] & 2) || !(call.arguments[3] & 1) ||
                              (call.arguments[3] & 0x20)))
    return 0;
  unsigned fd1 = (layout >> 12) & 15, fd2 = (layout >> 16) & 15;
  struct file *first = fd1 ? task_fd(operand(&call, fd1)) : 0;
  /* Non-output lseek and descriptor-table fcntl (F_DUPFD/F_GETFD/F_SETFD/F_DUPFD_CLOEXEC)
   * never alter file state or output stream metadata; skip emitting trace frames for them. */
  if (number == __NR_lseek ||
      (number == __NR_fcntl &&
       (call.arguments[1] <= LINUX_F_SETFD || call.arguments[1] == LINUX_F_DUPFD_CLOEXEC))) {
    if (call.arguments[0] > LINUX_STDERR_FD && first != task_fd(1) && first != task_fd(2) &&
        !stream_object(owner, first, 0))
      return 0;
  }
  unsigned io = descriptor_io(number);
  if (io || number == __NR_sendmsg || number == __NR_sendto) {
    unsigned type = first ? BPF_CORE_READ(first, f_inode, i_mode) & 0170000 : 0;
    int stream_write = number == __NR_write || number == __NR_writev || !io;
    if (stream_write && (type == 0010000 || type == 0140000) &&
        (first == task_fd(1) || first == task_fd(2) || stream_object(owner, first, 0)))
      call.output = 1;
    else if (io) {
      descriptor_use(state, owner, first, call.arguments[0], io == 2);
      return 0;
    }
  }
  if (previous)
    __sync_fetch_and_or(&state->metadata_lost, 8);
  call.id = next_file();
  if (!call.id || bpf_map_update_elem(&metadata_calls, &pid, &call, BPF_ANY)) {
    __sync_fetch_and_or(&state->metadata_lost, 16);
    return 0;
  }
  if ((number == __NR_execve || number == __NR_execveat) &&
      bpf_map_update_elem(&exec_tids, &task, &pid, BPF_ANY))
    __sync_fetch_and_or(&state->metadata_lost, 16);
  struct pi_domain_event *event = metadata_begin(owner, call.id, PI_CALL, state);
  if (!event)
    return 0;
  struct pi_call_head {
    __u32 number, layout;
    __u64 args[6];
    struct pi_event_file first, second;
  };
  struct pi_call_head *head = (struct pi_call_head *)event->bytes;
  __builtin_memset(head, 0, sizeof(*head));
  head->number = number;
  head->layout = layout;
  head->first = event_file(first);
  __builtin_memcpy(head->args, call.arguments, sizeof(head->args));
  if (fd2)
    head->second = event_file(task_fd(operand(&call, fd2)));
  if (number == __NR_clone3 && bpf_probe_read_user(&head->args[0], 8, (void *)call.arguments[0]))
    event->error = -14;
  if (number == __NR_openat2 && bpf_probe_read_user(&head->args[2], 8, (void *)call.arguments[2]))
    event->error = -14;
  if (number == __NR_sendmsg) {
    struct { void *name; unsigned long name_size; void *vectors; unsigned long count;
             void *control; unsigned long control_size; } message;
    head->args[5] = bpf_probe_read_user(&message, sizeof(message), (void *)call.arguments[1]) ||
                    message.name || message.control_size;
  }
  event->size = sizeof(*head);
  metadata_emit(event, state);
  execution_path(owner, &call, state, (layout >> 4) & 15, PI_PATH);
  execution_path(owner, &call, state, (layout >> 8) & 15, PI_PATH2);
  return 0;
}
/* Classify the address the kernel accepted, after copying it from the caller. */
static __always_inline int emit_socket_address(unsigned long long *context, unsigned long expected_nr) {
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (!state)
    return 0;
  __u32 pid = (__u32)metadata_task(state);
  struct metadata_call *call = bpf_map_lookup_elem(&metadata_calls, &pid);
  if (!call || call->owner != owner || call->number != expected_nr ||
      call->task != (__u64)bpf_get_current_task_btf())
    return 0;
  struct pi_domain_event *event = metadata_begin(owner, call->id, PI_UNIX_ADDRESS, state);
  if (event) {
    unsigned size = context[2] < 110 ? context[2] : 110;
    event->size = size;
    event->error = bpf_probe_read_kernel(event->bytes, size, (void *)context[1]);
    metadata_emit(event, state);
  }
  return 0;
}
SEC("fentry/security_socket_connect")
int execution_connect(unsigned long long *context) {
  return emit_socket_address(context, __NR_connect);
}
SEC("fentry/security_socket_bind")
int execution_bind(unsigned long long *context) {
  return emit_socket_address(context, __NR_bind);
}
SEC("fentry/__secure_computing")
int metadata_secure(unsigned long long *context) {
  (void)context;
  return metadata_enter((void *)bpf_task_pt_regs(bpf_get_current_task_btf()), 1);
}
SEC("raw_tp/sys_enter")
int metadata_ordinary(struct bpf_raw_tracepoint_args *context) {
  return metadata_enter((void *)context->args[0], 0);
}
/* Only a pipe/socket that is one of this image's output descriptions reaches
 * this path. The return value, rather than the requested count, bounds bytes. */
struct output_copy {
  __u64 owner, id, left;
  const unsigned char *buffer;
  const struct output_vector { const unsigned char *base; unsigned long len; } *vectors;
  __u64 available;
  unsigned index, count;
  struct pi_domain_state *state;
};
static long output_chunk(__u32 iteration, void *context) {
  (void)iteration;
  struct output_copy *copy = context;
  if (!copy->left)
    return 1;
  if (!copy->available) {
    struct output_vector vector;
    if (copy->index >= copy->count ||
        bpf_probe_read_user(&vector, sizeof(vector), &copy->vectors[copy->index++]))
      return 1;
    copy->buffer = vector.base;
    copy->available = vector.len;
    if (!copy->available)
      return 0;
  }
  unsigned long size = copy->left < copy->available ? copy->left : copy->available;
  if (size > PI_DOMAIN_EVENT_BYTES)
    size = PI_DOMAIN_EVENT_BYTES;
  struct pi_domain_event *event = metadata_begin(copy->owner, copy->id, PI_OUTPUT, copy->state);
  if (!event)
    return 1;
  event->size = size;
  event->error = bpf_probe_read_user(event->bytes, size, copy->buffer);
  metadata_emit(event, copy->state);
  copy->buffer += size;
  copy->available -= size;
  copy->left -= size;
  return event->error ? 1 : 0;
}
static int capture_output(struct metadata_call *call, long result, struct pi_domain_state *state) {
  struct output_copy copy = {.owner = call->owner, .id = call->id, .left = result, .state = state};
  if (call->number == __NR_writev) {
    copy.vectors = (void *)call->arguments[1];
    copy.count = call->arguments[2];
  } else if (call->number == __NR_sendmsg) {
    struct { void *name; unsigned long name_size; void *vectors; unsigned long count;
             void *control; unsigned long control_size; } msg;
    if (bpf_probe_read_user(&msg, sizeof(msg), (void *)call->arguments[1]) ||
        msg.name || msg.control_size || msg.count > 1024)
      return -1;
    copy.vectors = msg.vectors;
    copy.count = msg.count;
  } else {
    copy.buffer = (void *)call->arguments[1];
    copy.available = call->arguments[2];
  }
  if (copy.count > 1024 || result > PI_DOMAIN_TRACE_BYTES)
    return -1;
  long done = bpf_loop(1024 + PI_DOMAIN_TRACE_BYTES / PI_DOMAIN_EVENT_BYTES + 2, output_chunk, &copy, 0);
  return done < 0 || copy.left ? -1 : 0;
}

SEC("raw_tp/sys_exit")
int metadata_return(struct bpf_raw_tracepoint_args *context) {
  struct pt_regs *registers = (void *)context->args[0];
  unsigned long number = BPF_CORE_READ(registers, orig_ax);
  if (!call_layout(number))
    return 0;
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (!state)
    return 0;
  if (descriptor_io(number))
    finish_descriptor_use(state, owner, context->args[1]);
  __u32 pid = (__u32)metadata_task(state);
  struct metadata_call *call = bpf_map_lookup_elem(&metadata_calls, &pid);
  if (!call || call->owner != owner || call->task != (__u64)bpf_get_current_task_btf() ||
      call->number != number) {
    /* Pure I/O, private mappings and tasks first entering this cgroup have no pair. */
    return 0;
  }
  long value = context->args[1];
  if (value < 0 && (number == __NR_execve || number == __NR_execveat)) {
    __u64 task_key = (__u64)bpf_get_current_task_btf();
    bpf_map_delete_elem(&exec_tids, &task_key);
  }
  int output_error = call->output && value > 0 ? capture_output(call, value, state) : 0;
  struct pi_domain_event *event = metadata_begin(owner, call->id, 6, state);
  if (!event)
    return 0;
  if (!metadata_number(number) && number != __NR_uname) {
    struct {
      __s64 result;
      struct pi_event_file first, second;
      __s32 lock;
      __u32 pad;
    } done = {.result = context->args[1], .lock = -1};
    if (done.result >= 0) {
      if (number == __NR_open || number == __NR_openat || number == __NR_openat2 ||
          number == __NR_creat || number == __NR_socket || number == __NR_accept || number == __NR_accept4)
        done.first = event_file(task_fd(done.result));
      if (number == __NR_pipe || number == __NR_pipe2 || number == __NR_socketpair) {
        int ends[2];
        void *address = (void *)call->arguments[number == __NR_socketpair ? 3 : 0];
        if (bpf_probe_read_user(ends, sizeof(ends), address))
          event->error = -14;
        else {
          done.first = event_file(task_fd(ends[0]));
          done.second = event_file(task_fd(ends[1]));
        }
      }
      if (number == __NR_ioctl || number == __NR_fcntl) {
        struct file *file = task_fd(call->arguments[0]);
        if (file)
          done.pad = BPF_CORE_READ(file, f_flags);
      }
      if (number == __NR_bind) {
        struct file *file = task_fd(call->arguments[0]);
        struct socket *sock = file ? (struct socket *)BPF_CORE_READ(file, private_data) : 0;
        struct sock *sk = sock ? BPF_CORE_READ(sock, sk) : 0;
        if (sk)
          done.pad = BPF_CORE_READ(sk, __sk_common.skc_num);
      }
      if (number == __NR_capget) {
        __u32 header[2], capabilities[6] = {};
        if (!bpf_probe_read_user(header, sizeof(header), (void *)call->arguments[0])) {
          unsigned bytes = header[0] == 0x19980330 ? 12 :
                           header[0] == 0x20080522 || header[0] == 0x20071026 ? 24 : 0;
          if (bytes && !bpf_probe_read_user(capabilities, bytes, (void *)call->arguments[1]) &&
              !(capabilities[0] | capabilities[1] | capabilities[2] | capabilities[3] |
                capabilities[4] | capabilities[5])) {
            done.lock = 0;
            done.pad = header[1];
          }
        }
      }
      if (number == __NR_sched_getparam) {
        __s32 priority;
        if (bpf_probe_read_user(&priority, sizeof(priority), (void *)call->arguments[1]))
          event->error = -14;
        else
          done.lock = priority;
      }
      if (number == __NR_fcntl && ((call->arguments[1] >= 5 && call->arguments[1] <= 7) ||
                                  (call->arguments[1] >= 36 && call->arguments[1] <= 38))) {
        short type;
        if (bpf_probe_read_user(&type, sizeof(type), (void *)call->arguments[2]))
          event->error = -14;
        else
          done.lock = type;
      }
    }
    if (output_error)
      event->error = -7;
    event->kind = PI_RETURN;
    __builtin_memcpy(event->bytes, &done, sizeof(done));
    event->size = sizeof(done);
    metadata_emit(event, state);
    bpf_map_delete_elem(&metadata_calls, &pid);
    return 0;
  }
  struct returned {
    __s64 number;
    __s64 result;
    __u64 address;
    __u32 size;
    __u32 pad;
    unsigned char bytes[sizeof(struct new_utsname)];
  };
  struct returned *result = (void *)event->bytes;
  result->number = number;
  result->result = context->args[1];
  result->pad = 0;
  unsigned address = number == __NR_newfstatat ? 2 : number == __NR_statx ? 4 : 1;
  result->address = call->arguments[number == __NR_uname ? 0 : address];
  unsigned bytes = number == __NR_uname ? sizeof(struct new_utsname) : number == __NR_statx ? 256 : 144;
  result->size = result->result < 0 ? 0 : bytes;
  event->size = 32 + result->size;
  if (event->size > sizeof(event->bytes))
    event->error = -E2BIG;
  else if (result->size) {
    event->error = bpf_probe_read_user(result->bytes, result->size, (void *)result->address);
    if (!event->error && metadata_number(number))
      event->error = project_stat_result(owner, number, result->bytes, (void *)result->address);
  }
  metadata_emit(event, state);
  bpf_map_delete_elem(&metadata_calls, &pid);
  return 0;
}
SEC("fentry/security_inode_getattr")
int metadata_descriptor(unsigned long long *context) {
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (!state)
    return 0;
  __u32 pid = (__u32)metadata_task(state);
  struct metadata_call *call = bpf_map_lookup_elem(&metadata_calls, &pid);
  if (!call || call->owner != owner || !metadata_number(call->number))
    return 0;
  struct pi_domain_event *event = metadata_begin(owner, call->id, 7, state);
  if (!event)
    return 0;
  long length = bpf_d_path((struct path *)context[0], (char *)event->bytes, sizeof(event->bytes));
  if (length < 0)
    event->error = length;
  else
    event->size = length;
  metadata_emit(event, state);
  return 0;
}
SEC("fentry/security_file_open")
int execution_open(unsigned long long *context) {
  struct file *file = (void *)context[0];
  struct inode *inode = file ? BPF_CORE_READ(file, f_inode) : 0;
  __u64 ptr = (__u64)inode;
  if (ptr && bpf_map_lookup_elem(&owned_inodes, &ptr)) {
    __u64 open_owner = 0;
    current_domain(&open_owner);
    revoke_owned_inode(inode, open_owner);
  }
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (!state)
    return 0;
  __u32 pid = (__u32)metadata_task(state);
  struct metadata_call *call = bpf_map_lookup_elem(&metadata_calls, &pid);
  if (!call) {
    __u64 task_key = (__u64)bpf_get_current_task_btf();
    __u32 *prior = bpf_map_lookup_elem(&exec_tids, &task_key);
    if (prior)
      call = bpf_map_lookup_elem(&metadata_calls, prior);
  }
  if (!call || call->owner != owner)
    return 0;
  struct pi_domain_event *event = metadata_begin(owner, call->id, PI_OPEN_FILE, state);
  if (event) {
    struct pi_event_file head = event_file(file);
    __builtin_memcpy(event->bytes, &head, sizeof(head));
    long n = bpf_d_path(&file->f_path, (char *)event->bytes + sizeof(head), sizeof(event->bytes) - sizeof(head));
    if (n < 0)
      event->error = n;
    else
      event->size = sizeof(head) + n;
    metadata_emit(event, state);
  }
  return 0;
}
/* Tracepoint task_struct IDs are in the initial namespace. All journal IDs use
 * the collector's PID namespace, including children born below it. */
static __noinline __u32 domain_tid(struct task_struct *task, struct pi_domain_state *state) {
  struct pid *pid = BPF_CORE_READ(task, thread_pid);
  unsigned level = BPF_CORE_READ(pid, level);
  for (int i = 0; i <= 32 && i <= level; i++) {
    struct upid entry = {};
    const struct upid *numbers = __builtin_preserve_access_index(&pid->numbers[0]);
    if (bpf_probe_read_kernel(&entry, sizeof(entry), numbers + i))
      break;
    if (BPF_CORE_READ(entry.ns, ns.inum) == state->namespace_inode)
      return entry.nr;
  }
  __sync_fetch_and_or(&state->metadata_lost, 1);
  return 0;
}
SEC("raw_tp/sched_process_fork")
int execution_fork(struct bpf_raw_tracepoint_args *context) {
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (!state)
    return 0;
  struct task_struct *parent = (void *)context->args[0];
  struct task_struct *child = (void *)context->args[1];
  struct pi_domain_event *event = metadata_begin(owner, next_file(), PI_FORK, state);
  if (event) {
    struct { __u32 tid, tgid, shared_fs, shared_files; } birth = {
      domain_tid(child, state), domain_tid(BPF_CORE_READ(child, group_leader), state),
      BPF_CORE_READ(parent, fs) == BPF_CORE_READ(child, fs),
      BPF_CORE_READ(parent, files) == BPF_CORE_READ(child, files)
    };
    __builtin_memcpy(event->bytes, &birth, sizeof(birth));
    event->size = sizeof(birth);
    metadata_emit(event, state);
  }
  return 0;
}

static void completed(int asynchronous, long result);
static struct pi_version_clock *version_clock(void);
struct sig_ign_ctx {
  const char *base;
  __u64 stride;
  __u64 handler_off;
  __u64 mask;
};
static long scan_sig_ign(unsigned long i, struct sig_ign_ctx *ctx) {
  if (i >= 64)
    return 1;
  void *handler = 0;
  bpf_probe_read_kernel(&handler, sizeof(handler), ctx->base + i * ctx->stride + ctx->handler_off);
  if (handler == (void *)1UL)
    ctx->mask |= (1ULL << i);
  return 0;
}
struct exec_vec_copy {
  __u64 owner, id;
  unsigned long addr, left;
  struct pi_domain_state *state;
  int err;
};
static long exec_vec_chunk(__u32 iteration, void *context) {
  (void)iteration;
  struct exec_vec_copy *c = context;
  if (!c->left || c->err)
    return 1;
  struct pi_domain_event *ev = metadata_begin(c->owner, c->id, PI_EXEC_VEC, c->state);
  if (!ev) {
    c->err = -12;
    return 1;
  }
  unsigned n = c->left > PI_DOMAIN_EVENT_BYTES ? PI_DOMAIN_EVENT_BYTES : (unsigned)c->left;
  if (bpf_probe_read_user(ev->bytes, n, (const void *)c->addr)) {
    ev->error = -14;
    c->err = -14;
    metadata_emit(ev, c->state);
    return 1;
  }
  ev->size = n;
  metadata_emit(ev, c->state);
  c->addr += n;
  c->left -= n;
  return c->left ? 0 : 1;
}
static __noinline int is_dev_null_file(struct file *f, struct inode *ino, struct task_struct *task) {
  if (!f || !ino || BPF_CORE_READ(ino, i_rdev) != ((1U << 20) | 3U))
    return 0;
  struct dentry *d = BPF_CORE_READ(f, f_path.dentry);
  struct vfsmount *vfsmnt = BPF_CORE_READ(f, f_path.mnt);
  if (!d || !vfsmnt)
    return 0;
  struct mount *mnt = (void *)vfsmnt - bpf_core_field_offset(struct mount, mnt);
  if (d == BPF_CORE_READ(vfsmnt, mnt_root)) {
    struct mount *pm = BPF_CORE_READ(mnt, mnt_parent);
    if (!pm || pm == mnt)
      return 0;
    d = BPF_CORE_READ(mnt, mnt_mountpoint);
    mnt = pm;
    vfsmnt = (void *)mnt + bpf_core_field_offset(struct mount, mnt);
    if (!d)
      return 0;
  }
  if (!BPF_CORE_READ(d, d_hash.pprev) || BPF_CORE_READ(d, d_name.len) != 4)
    return 0;
  char name[4] = {};
  if (bpf_probe_read_kernel(name, 4, BPF_CORE_READ(d, d_name.name)) ||
      name[0] != 'n' || name[1] != 'u' || name[2] != 'l' || name[3] != 'l')
    return 0;
  struct dentry *p = BPF_CORE_READ(d, d_parent);
  if (!p)
    return 0;
  if (p == BPF_CORE_READ(vfsmnt, mnt_root)) {
    struct mount *pm = BPF_CORE_READ(mnt, mnt_parent);
    if (!pm || pm == mnt)
      return 0;
    p = BPF_CORE_READ(mnt, mnt_mountpoint);
    mnt = pm;
    vfsmnt = (void *)mnt + bpf_core_field_offset(struct mount, mnt);
    if (!p)
      return 0;
  }
  if (!BPF_CORE_READ(p, d_hash.pprev) || BPF_CORE_READ(p, d_name.len) != 3)
    return 0;
  char pname[3] = {};
  if (bpf_probe_read_kernel(pname, 3, BPF_CORE_READ(p, d_name.name)) ||
      pname[0] != 'd' || pname[1] != 'e' || pname[2] != 'v')
    return 0;
  struct dentry *root = BPF_CORE_READ(p, d_parent);
  struct dentry *task_root = BPF_CORE_READ(task, fs, root.dentry);
  struct vfsmount *task_mnt = BPF_CORE_READ(task, fs, root.mnt);
  return root && root == task_root && vfsmnt == task_mnt;
}
static __noinline void emit_exec_identity(__u64 owner, __u64 exec_id, struct pi_domain_state *state,
                                          struct task_struct *task) {
  struct file *f0 = task_fd(0), *f1 = task_fd(1), *f2 = task_fd(2);
  if (!f1 || !f2)
    return;
  struct pi_event_file ef0 = event_file(f0), ef1 = event_file(f1), ef2 = event_file(f2);
  unsigned flags = 0;
  struct file *fds[3] = {f0, f1, f2};
  struct pi_event_file efs[3] = {ef0, ef1, ef2};
  for (int i = 0; i < 3; i++) {
    if (!fds[i])
      continue;
    unsigned m = efs[i].mode & 0170000;
    if (m == 0010000 || m == 0140000)
      continue;
    if (m == 0020000 && is_dev_null_file(fds[i], BPF_CORE_READ(fds[i], f_inode), task)) {
      flags |= (1U << i);
      continue;
    }
    return;
  }
  const struct cred *cred = BPF_CORE_READ(task, cred);
  if (!cred)
    return;
  unsigned uid = BPF_CORE_READ(cred, uid.val), gid = BPF_CORE_READ(cred, gid.val);
  if (uid != BPF_CORE_READ(cred, euid.val) || uid != BPF_CORE_READ(cred, suid.val) ||
      uid != BPF_CORE_READ(cred, fsuid.val) || gid != BPF_CORE_READ(cred, egid.val) ||
      gid != BPF_CORE_READ(cred, sgid.val) || gid != BPF_CORE_READ(cred, fsgid.val))
    return;
  __u64 c0 = 0, c1 = 0, c2 = 0, c3 = 0;
  const char *cb = (const char *)cred;
  bpf_probe_read_kernel(&c0, 8, cb + bpf_core_field_offset(struct cred, cap_inheritable));
  bpf_probe_read_kernel(&c1, 8, cb + bpf_core_field_offset(struct cred, cap_permitted));
  bpf_probe_read_kernel(&c2, 8, cb + bpf_core_field_offset(struct cred, cap_effective));
  bpf_probe_read_kernel(&c3, 8, cb + bpf_core_field_offset(struct cred, cap_ambient));
  if (c0 | c1 | c2 | c3)
    return;
  struct group_info *gi = BPF_CORE_READ(cred, group_info);
  int ng = gi ? BPF_CORE_READ(gi, ngroups) : 0;
  if (ng < 0 || ng > (int)PI_EXEC_MAX_GROUPS)
    return;
  struct mm_struct *mm = BPF_CORE_READ(task, mm);
  unsigned long arg_s = BPF_CORE_READ(mm, arg_start), arg_e = BPF_CORE_READ(mm, arg_end);
  unsigned long env_s = BPF_CORE_READ(mm, env_start), env_e = BPF_CORE_READ(mm, env_end);
  if (arg_e <= arg_s || env_e < env_s)
    return;
  unsigned long arg_len = arg_e - arg_s, env_len = env_e - env_s;
  if (arg_len > PI_EXEC_MAX_VEC_BYTES || env_len > PI_EXEC_MAX_VEC_BYTES ||
      arg_len + env_len > PI_EXEC_MAX_VEC_BYTES)
    return;
  struct pi_version_clock *clk = version_clock();
  __u64 exec_ver = (!clk || clk->lost || state->uncertain) ? 0 : clk->version;
  if (!exec_ver)
    return;
  struct sighand_struct *sighand = BPF_CORE_READ(task, sighand);
  struct sig_ign_ctx sctx = {
    .base = (const char *)sighand + bpf_core_field_offset(struct sighand_struct, action),
    .stride = bpf_core_type_size(struct k_sigaction),
    .handler_off = bpf_core_field_offset(struct k_sigaction, sa) +
                   bpf_core_field_offset(struct sigaction, sa_handler),
    .mask = 0,
  };
  if (sighand)
    bpf_loop(64, scan_sig_ign, &sctx, 0);
  struct signal_struct *sig = BPF_CORE_READ(task, signal);
  if (!sig)
    return;
  struct pi_domain_event *ev = metadata_begin(owner, exec_id, PI_EXEC_CONTEXT, state);
  if (!ev)
    return;
  struct pi_exec_context *ctx = (struct pi_exec_context *)ev->bytes;
  ctx->exec_version = exec_ver;
  ctx->fds[0] = ef0;
  ctx->fds[1] = ef1;
  ctx->fds[2] = ef2;
  ctx->cwd = event_inode(BPF_CORE_READ(task, fs, pwd.dentry, d_inode));
  ctx->sig_blk = BPF_CORE_READ(task, blocked.sig[0]);
  ctx->sig_ign = sctx.mask;
  if (bpf_probe_read_kernel(ctx->rlim, sizeof(ctx->rlim),
                            (const char *)sig + bpf_core_field_offset(struct signal_struct, rlim)))
    return;
  ctx->flags = flags;
  ctx->umask = BPF_CORE_READ(task, fs, umask) & 0777U;
  ctx->uid = uid;
  ctx->euid = uid;
  ctx->gid = gid;
  ctx->egid = gid;
  ctx->policy = BPF_CORE_READ(task, policy) |
                (BPF_CORE_READ_BITFIELD_PROBED(task, sched_reset_on_fork) ? 0x40000000U : 0U);
  ctx->priority = BPF_CORE_READ(task, rt_priority);
  ctx->nice = BPF_CORE_READ(task, static_prio) - 120;
  ctx->ngroups = (unsigned)ng;
  ctx->cpumask_len = 0;
  ctx->nodemask_len = 0;
  ctx->arg_len = (unsigned)arg_len;
  ctx->env_len = (unsigned)env_len;
  __builtin_memset(ctx->comm, 0, sizeof(ctx->comm));
  bpf_get_current_comm(ctx->comm, sizeof(ctx->comm));
  unsigned clen = bpf_core_field_size(task->cpus_mask);
  if (clen > PI_EXEC_CPUMASK_BYTES)
    clen = PI_EXEC_CPUMASK_BYTES;
  const void *cptr = BPF_CORE_READ(task, cpus_ptr);
  if (cptr && clen) {
    ctx->cpumask_len = clen;
    bpf_probe_read_kernel(ctx->cpumask, clen, cptr);
  }
  if (bpf_core_field_exists(task->mems_allowed)) {
    unsigned nlen = bpf_core_field_size(task->mems_allowed);
    if (nlen > PI_EXEC_NODEMASK_BYTES)
      nlen = PI_EXEC_NODEMASK_BYTES;
    if (nlen) {
      ctx->nodemask_len = nlen;
      bpf_probe_read_kernel(ctx->nodemask, nlen,
                            (const char *)task + bpf_core_field_offset(struct task_struct, mems_allowed));
    }
  }
  __u64 gbytes = ((__u64)(unsigned)ng & 0xffULL) * sizeof(__u32);
  if (gbytes > sizeof(ctx->groups))
    return;
  if (gbytes > 0 && gi)
    bpf_probe_read_kernel(ctx->groups, (__u32)gbytes,
                          (const char *)gi + bpf_core_field_offset(struct group_info, gid));
  ev->size = (unsigned)__builtin_offsetof(struct pi_exec_context, groups) + (unsigned)gbytes;
  metadata_emit(ev, state);
  struct exec_vec_copy copy = {owner, exec_id, arg_s, arg_len, state, 0};
  if (env_s == arg_e) {
    copy.left = arg_len + env_len;
    bpf_loop(PI_EXEC_MAX_VEC_BYTES / PI_DOMAIN_EVENT_BYTES + 2, exec_vec_chunk, &copy, 0);
  } else {
    bpf_loop(PI_EXEC_MAX_VEC_BYTES / PI_DOMAIN_EVENT_BYTES + 2, exec_vec_chunk, &copy, 0);
    if (!copy.err && env_len) {
      copy.addr = env_s;
      copy.left = env_len;
      bpf_loop(PI_EXEC_MAX_VEC_BYTES / PI_DOMAIN_EVENT_BYTES + 2, exec_vec_chunk, &copy, 0);
    }
  }
}
SEC("raw_tp/sched_process_exec")
int metadata_exec(struct bpf_raw_tracepoint_args *context) {
  /* Exec image loading (and its touch_atime) finishes before PTRACE_EVENT_EXEC stops the task.
   * Settle pending inode activity here so admission queries on the held process do not deadlock. */
  completed(0, 0);
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (!state)
    return 0;
  struct task_struct *task = (void *)bpf_get_current_task_btf();
  __u32 pid = BPF_CORE_READ(task, pid);
  stream_object(owner, task_fd(1), 1);
  stream_object(owner, task_fd(2), 1);
  struct linux_binprm *image = (void *)context->args[2];
  __u64 task_key = (__u64)task;
  __u32 *prior_tid = bpf_map_lookup_elem(&exec_tids, &task_key);
  __u32 current_tid = metadata_task(state);
  __u32 previous = prior_tid ? *prior_tid : current_tid;
  if (context->args[1] != pid && !prior_tid)
    __sync_fetch_and_or(&state->metadata_lost, 1);
  bpf_map_delete_elem(&exec_tids, &task_key);
  __u64 exec_id = next_file();
  int emit_ok = 0;
  struct pi_domain_event *event = metadata_begin(owner, exec_id, PI_EXEC, state);
  if (event) {
    struct { struct pi_event_file file; __u32 previous, broker; } head = {
      .file = event_file(BPF_CORE_READ(image, file)), .previous = previous, .broker = 0,
    };
    __builtin_memcpy(event->bytes, &head, sizeof(head));
    long n = bpf_probe_read_kernel_str(event->bytes + sizeof(head),
                                       sizeof(event->bytes) - sizeof(head), BPF_CORE_READ(image, filename));
    if (n <= 0 || n >= (long)(sizeof(event->bytes) - sizeof(head)))
      event->error = -36;
    else {
      event->size = sizeof(head) + n;
      emit_ok = 1;
    }
    metadata_emit(event, state);
  }
  if (emit_ok && state->recording == 2)
    emit_exec_identity(owner, exec_id, state, task);
  /* de_thread transfers the leader's TID to this task. Its old key never gets
   * a sys_exit; the successful image installation closes that call instead. */
  if (previous != current_tid) {
    struct metadata_call *call = bpf_map_lookup_elem(&metadata_calls, &previous);
    if (call && call->owner == owner && call->task == task_key) {
      struct pi_domain_event *end = metadata_begin(owner, call->id, 9, state);
      if (end)
        metadata_emit(end, state);
      bpf_map_delete_elem(&metadata_calls, &previous);
    }
  }
  return 0;
}
SEC("raw_tp/sched_process_exit") int metadata_exit(void *context) {
  (void)context;
  __u64 tid = bpf_get_current_pid_tgid();
  bpf_map_delete_elem(&pending_uses, &tid);
  __u64 task_key = (__u64)bpf_get_current_task_btf();
  bpf_map_delete_elem(&exec_tids, &task_key);
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (state) {
    struct pi_domain_event *exit = metadata_begin(owner, next_file(), PI_EXIT, state);
    if (exit) {
      __u32 code = BPF_CORE_READ((struct task_struct *)bpf_get_current_task_btf(), exit_code);
      __builtin_memcpy(exit->bytes, &code, sizeof(code));
      exit->size = sizeof(code);
      metadata_emit(exit, state);
    }
    __u32 pid = (__u32)metadata_task(state);
    struct metadata_call *call = bpf_map_lookup_elem(&metadata_calls, &pid);
    if (call && call->owner == owner) {
      struct pi_domain_event *event = metadata_begin(owner, call->id, 9, state);
      if (event)
        metadata_emit(event, state);
      bpf_map_delete_elem(&metadata_calls, &pid);
    }
  }
  return 0;
}

struct seq_file;
struct bpf_iter_meta {
  struct seq_file *seq;
  __u64 session_id;
  __u64 seq_num;
};
struct bpf_iter__task_file {
  struct bpf_iter_meta *meta;
  struct task_struct *task;
  __u32 fd;
  struct file *file;
};
SEC("iter/task_file") int admission_query(struct bpf_iter__task_file *context) {
  struct file *file = context->file;
  if (!file || !context->task)
    return 0;
  struct inode *inode = BPF_CORE_READ(file, f_inode);
  struct pi_domain_admission result = {.descriptor = context->fd,
                                       .device = BPF_CORE_READ(inode, i_sb, s_dev),
                                       .inode = BPF_CORE_READ(inode, i_ino),
                                       .filesystem = BPF_CORE_READ(inode, i_sb, s_magic),
                                       .mode = BPF_CORE_READ(inode, i_mode),
                                       .writers = BPF_CORE_READ(inode, i_writecount.counter),
                                       .mappings =
                                           BPF_CORE_READ(inode, i_mapping, i_mmap_writable.counter),
                                       .direct_io = BPF_CORE_READ(inode, i_dio_count.counter),
                                       .inode_lock = BPF_CORE_READ(inode, i_rwsem.count.counter)};
  return bpf_seq_write(context->meta->seq, &result, sizeof(result)) < 0;
}

static struct pi_version_clock *version_clock(void) {
  __u32 zero = 0;
  return bpf_map_lookup_elem(&clock, &zero);
}
static void advance(__u64 *value, __u64 next, struct pi_version_clock *clock) {
  __u64 previous = *value;
  for (unsigned attempt = 0; attempt < PI_DOMAIN_UPDATE_ATTEMPTS; attempt++) {
    if (previous >= next)
      return;
    __u64 actual = __sync_val_compare_and_swap(value, previous, next);
    if (actual == previous)
      return;
    previous = actual;
  }
  __sync_fetch_and_or(&clock->lost, 2);
}
static struct pending_write *pending_write(__u64 task) {
  struct pending_write *pending = bpf_map_lookup_elem(&writing, &task);
  if (!pending) {
    __u32 zero = 0;
    struct pending_write *empty = bpf_map_lookup_elem(&empty_pending, &zero);
    if (empty)
      bpf_map_update_elem(&writing, &task, empty, BPF_NOEXIST);
    pending = bpf_map_lookup_elem(&writing, &task);
  }
  if (!pending) {
    struct pi_version_clock *clock = version_clock();
    if (clock)
      __sync_fetch_and_or(&clock->lost, 4);
  }
  return pending;
}

static __always_inline struct pi_object_version *stored_version(struct pi_domain_record key) {
  if (key.type == 1) return bpf_map_lookup_elem(&versions, &key);
  if ((key.type & 0xfULL) == 4ULL) return bpf_map_lookup_elem(&entry_versions, &key);
  if (key.type) return bpf_map_lookup_elem(&mount_versions, &key);
  __u32 bucket = key.first;
  return bpf_map_lookup_elem(&overflow_versions, &bucket);
}
static __always_inline struct pi_object_version *write_version(struct pi_domain_record *key, __u64 memfd_device) {
  struct pi_object_version empty = {};
  if ((key->type & 0xfULL) == 4ULL) {
    struct pi_object_version *object = bpf_map_lookup_elem(&entry_versions, key);
    if (!object) {
      bpf_map_update_elem(&entry_versions, key, &empty, BPF_NOEXIST);
      object = bpf_map_lookup_elem(&entry_versions, key);
    }
    if (object) return object;
  } else if (key->type != 1) {
    struct pi_object_version *object = bpf_map_lookup_elem(&mount_versions, key);
    if (!object) {
      bpf_map_update_elem(&mount_versions, key, &empty, BPF_NOEXIST);
      object = bpf_map_lookup_elem(&mount_versions, key);
    }
    if (object) return object;
  } else if (key->first != memfd_device) {
    struct pi_object_version *object = bpf_map_lookup_elem(&versions, key);
    if (!object) {
      bpf_map_update_elem(&versions, key, &empty, BPF_NOEXIST);
      object = bpf_map_lookup_elem(&versions, key);
    }
    if (object) return object;
  }
  __u32 bucket = version_bucket(*key, memfd_device);
  *key = (struct pi_domain_record){0, bucket, 1};
  return bpf_map_lookup_elem(&overflow_versions, &bucket);
}
struct retain_ctx {
  struct pending_write *pending;
  struct pi_domain_record key;
  struct pi_object_version *object;
  struct pi_version_clock *clock;
  unsigned binding;
  unsigned atime_only;
  unsigned retained;
};
static long retain_object_slot(unsigned long index, struct retain_ctx *ctx) {
  if (index >= PI_DOMAIN_PENDING_OBJECTS)
    return 1;
  struct pending_write *pending = ctx->pending;
  if (pending->objects[index].type == ctx->key.type &&
      pending->objects[index].first == ctx->key.first &&
      pending->objects[index].second == ctx->key.second) {
    if (!pending->asynchronous) pending->slot_flags[index] &= ~PI_SLOT_ASYNC_ONLY;
    if (!ctx->atime_only) pending->slot_flags[index] &= ~PI_SLOT_ATIME_ONLY;
    if (ctx->binding && !(pending->slot_flags[index] & PI_SLOT_BINDING)) {
      pending->slot_flags[index] |= PI_SLOT_BINDING;
      __sync_fetch_and_add(&ctx->object->binding_active, 1);
    }
    ctx->retained = 1;
    return 1;
  }
  if (!pending->objects[index].second) {
    pending->objects[index] = ctx->key;
    pending->slot_flags[index] =
      (pending->asynchronous ? PI_SLOT_ASYNC_ONLY : 0) |
      (ctx->atime_only ? PI_SLOT_ATIME_ONLY : 0) |
      (ctx->binding ? PI_SLOT_BINDING : 0);
    __sync_fetch_and_add(&ctx->object->active, 1);
    __sync_fetch_and_add(&ctx->clock->active, 1);
    if (ctx->binding)
      __sync_fetch_and_add(&ctx->object->binding_active, 1);
    ctx->retained = 1;
    return 1;
  }
  return 0;
}
static __always_inline int changed(struct pi_domain_record key, unsigned uncertain,
                                   unsigned long filesystem) {
  if (!key.second) return 0;
  struct pi_version_clock *clock = version_clock();
  if (!clock) return 0;
  struct pi_object_version *object = write_version(&key, clock->memfd_device);
  if (!object) {
    __sync_fetch_and_or(&clock->lost, 8);
    return 0;
  }
  if (uncertain & 64) {
    /* A released inode number can identify a new object. No old mapping can
     * survive that lifetime boundary, but outstanding syscall counters drain.
     */
    if (key.type) {
      if (__sync_lock_test_and_set(&object->uncertain, 0))
        __sync_fetch_and_sub(&clock->uncertain, 1);
      object->born = bpf_ktime_get_boot_ns();
      object->filesystem = filesystem;
    }
    uncertain &= ~64U;
  }
  if (object->born)
    uncertain &= ~32U;
  struct pending_write *pending = pending_write(bpf_get_current_pid_tgid());
  if (!pending)
    return 0;
  unsigned binding = uncertain & 8;
  unsigned atime_only = (uncertain & PI_WATCH_ATIME_ONLY) != 0;
  uncertain &= ~(8U | PI_WATCH_ATIME_ONLY);
  if (pending->asynchronous)
    uncertain |= 16;
  if (uncertain && !__sync_fetch_and_or(&object->uncertain, uncertain))
    __sync_fetch_and_add(&clock->uncertain, 1);
  struct retain_ctx rctx = {pending, key, object, clock, binding, atime_only, 0};
  bpf_loop(PI_DOMAIN_PENDING_OBJECTS, retain_object_slot, &rctx, 0);
  if (!rctx.retained) {
    __sync_fetch_and_or(&clock->lost, 16);
    return 0;
  }
  __u64 next = __sync_fetch_and_add(&clock->version, 1) + 1;
  if (!next)
    __sync_fetch_and_or(&clock->lost, 64);
  advance(&object->version, next, clock);
  if (!atime_only)
    advance(&object->non_atime_version, next, clock);
  if (binding)
    advance(&object->binding, next, clock);
  return 0;
}

static int inode_watch(struct inode *inode, unsigned uncertain) {
  unsigned mode = inode ? BPF_CORE_READ(inode, i_mode) & 0170000 : 0;
  return mode == 0100000 || mode == 0040000 || mode == 0120000
             ? changed((struct pi_domain_record){1, BPF_CORE_READ(inode, i_sb, s_dev),
                                                 BPF_CORE_READ(inode, i_ino)},
                       uncertain, uncertain & 64 ? BPF_CORE_READ(inode, i_sb, s_magic) : 0)
             : 0;
}
static int watch(struct dentry *entry, unsigned uncertain) {
  return entry ? inode_watch(BPF_CORE_READ(entry, d_inode), uncertain) : 0;
}
static int file_watch(struct file *file, unsigned uncertain) {
  return file ? watch(BPF_CORE_READ(file, f_path.dentry), uncertain) : 0;
}
static int path_watch(struct path *path) {
  return path ? watch(BPF_CORE_READ(path, dentry), 0) : 0;
}

static void completed(int asynchronous, long result);
static struct pi_version_clock *version_clock(void);
static int asynchronous_context(unsigned active) {
  __u64 task = bpf_get_current_pid_tgid();
  struct pending_write *pending =
      active ? pending_write(task) : bpf_map_lookup_elem(&writing, &task);
  if (pending)
    pending->asynchronous = active;
  if (!active)
    completed(1, 0);
  return 0;
}
SEC("fentry/io_issue_sqe") int ring_enter(void *context) {
  return asynchronous_context(1);
}
SEC("fexit/io_issue_sqe") int ring_exit(void *context) {
  return asynchronous_context(0);
}
SEC("fentry/io_submit_one") int aio_enter(void *context) {
  return asynchronous_context(1);
}
SEC("fexit/io_submit_one") int aio_exit(void *context) {
  return asynchronous_context(0);
}
SEC("fentry/security_inode_init_security")
int created_inode(unsigned long long *args) {
  struct inode *inode = (void *)args[0];
  if (inode) {
    __u64 owner = 0;
    __u64 ptr = (__u64)inode;
    if (metadata_state(&owner)) {
      revoke_owned_inode(inode, owner);
      bpf_map_update_elem(&owned_inodes, &ptr, &owner, BPF_ANY);
    } else {
      revoke_owned_inode(inode, 0);
    }
  }
  return inode_watch(inode, 64 | 8);
}
SEC("fentry/security_inode_free")
int freed_inode(unsigned long long *args) {
  revoke_owned_inode((void *)args[0], 0);
  return 0;
}
SEC("fentry/security_file_permission")
int permission(unsigned long long *args) {
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (state) {
    __u32 pid = (__u32)metadata_task(state);
    struct metadata_call *call = bpf_map_lookup_elem(&metadata_calls, &pid);
    if (call && call->owner == owner && call->task == (__u64)bpf_get_current_task_btf() &&
        (call->number == __NR_getdents || call->number == __NR_getdents64)) {
      struct pi_domain_event *event = metadata_begin(owner, call->id, 7, state);
      if (event) {
        long length = bpf_d_path(&((struct file *)args[0])->f_path, (char *)event->bytes,
                                 sizeof(event->bytes));
        if (length < 0)
          event->error = length;
        else
          event->size = length;
        metadata_emit(event, state);
      }
    }
  }
  return args[1] & 2 ? file_watch((void *)args[0], 0) : 0;
}
SEC("fentry/security_file_truncate")
int truncate_file(unsigned long long *args) {
  return file_watch((void *)args[0], 0);
}
static int ioctl_watch(unsigned long long *args) {
  unsigned command = args[1];
  if (command == TCGETS || command == TCGETA || command == TIOCGWINSZ ||
      command == FIONREAD || command == FIONCLEX || command == FIOCLEX)
    return 0;
  /* Track the entire syscall, but a terminal process-group query cannot
   * leave a pending file mutation after it returns on a redirected fd. */
  unsigned synchronous = command == TIOCGPGRP || command == FICLONE || command == FICLONERANGE;
  return file_watch((void *)args[0], synchronous ? 0 : PI_WATCH_UNKNOWN_IOCTL);
}
SEC("fentry/security_file_ioctl") int ioctl_file(unsigned long long *args) {
  return ioctl_watch(args);
}
SEC("fentry/security_file_ioctl_compat")
int ioctl_compat(unsigned long long *args) {
  return ioctl_watch(args);
}
static __always_inline void record_shared_inode_if_owned(struct file *file) {
  struct inode *inode = file ? BPF_CORE_READ(file, f_inode) : 0;
  __u64 ptr = (__u64)inode;
  __u64 *rec = ptr ? bpf_map_lookup_elem(&owned_inodes, &ptr) : 0;
  if (!rec)
    return;
  __u64 map_owner = 0;
  if (metadata_state(&map_owner) && *rec == map_owner)
    record_domain_shared_inode(map_owner, ptr);
  else
    revoke_owned_inode(inode, 0);
}
SEC("fentry/security_mmap_file") int map_file(unsigned long long *args) {
  unsigned count = bpf_get_func_arg_cnt(args);
  __u64 protection = 0;
  __u64 flags = 0;
  if ((count != 3 && count != 4) || bpf_get_func_arg(args, count - 2, &protection) ||
      bpf_get_func_arg(args, count - 1, &flags)) {
    struct pi_version_clock *clock = version_clock();
    if (clock)
      __sync_fetch_and_or(&clock->lost, 256);
    return 0;
  }
  if (flags & LINUX_MAP_SHARED)
    record_shared_inode_if_owned((void *)args[0]);
  return (protection & LINUX_PROT_WRITE) && (flags & LINUX_MAP_SHARED) ? file_watch((void *)args[0], 4) : 0;
}
/* OverlayFS swaps vma->vm_file to the upper backing file inside backing_file_mmap
 * without re-invoking security_mmap_file, so track backing inodes here for futex proof. */
SEC("fentry/backing_file_mmap") int map_backing_file(unsigned long long *args) {
  struct vm_area_struct *vma = (void *)args[1];
  unsigned long vm_flags = vma ? BPF_CORE_READ(vma, vm_flags) : 0;
  if (!(vm_flags & 8 /* VM_SHARED */))
    return 0;
  struct file *file = (void *)args[0];
  record_shared_inode_if_owned(file);
  return (vm_flags & 2 /* VM_WRITE */) ? file_watch(file, 4) : 0;
}
SEC("fentry/security_file_mprotect")
int protect_file(unsigned long long *args) {
  struct vm_area_struct *vma = (void *)args[0];
  if (!(args[2] & PROT_WRITE) || !(BPF_CORE_READ(vma, vm_flags) & 8 /* VM_SHARED */))
    return 0;
  struct file *file = BPF_CORE_READ(vma, vm_file);
  if (!file)
    return 0;
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (state)
    unsupported_syscall(state, owner, __NR_mprotect);
  return file_watch(file, 4);
}
/* The preliminary atime predicate can succeed on a read-only mount; the
 * update path runs only after the kernel has acquired mount write access.
 * Pure S_ATIME updates advance version for atime-sensitive queries without
 * invalidating non-atime content/directory/executable dependencies. */
SEC("fentry/inode_update_timestamps")
int access_time(unsigned long long *args) {
  unsigned flags = (unsigned)args[1];
  unsigned mode = (flags & ~LINUX_S_ATIME) == 0 ? PI_WATCH_ATIME_ONLY : 0;
  return inode_watch((void *)args[0], mode);
}
struct entry_hash_ctx {
  const unsigned char *buf;
  __u64 hash;
};
static long hash_entry_byte(unsigned long index, struct entry_hash_ctx *ctx) {
  if (index >= 256)
    return 1;
  ctx->hash = (ctx->hash ^ ctx->buf[index]) * 0x100000001b3ULL;
  return 0;
}
static __noinline void entry_watch(struct inode *dir, struct dentry *dentry) {
  if (!dir || !dentry)
    return;
  unsigned int iflags = BPF_CORE_READ(dir, i_flags);
  if (iflags & (LINUX_S_CASEFOLD | LINUX_S_ENCRYPTED)) {
    inode_watch(dir, 8);
    return;
  }
  __u32 len = BPF_CORE_READ(dentry, d_name.len);
  const unsigned char *name = BPF_CORE_READ(dentry, d_name.name);
  __u32 zero = 0;
  unsigned char *buf = bpf_map_lookup_elem(&entry_name_scratch, &zero);
  if (!name || !buf || !len || len > PI_ENTRY_NAME_MAX ||
      bpf_probe_read_kernel(buf, len & 0xffU, name)) {
    inode_watch(dir, 8);
    return;
  }
  struct entry_hash_ctx hctx = {buf, 0xcbf29ce484222325ULL};
  bpf_loop(len, hash_entry_byte, &hctx, 0);
  struct pi_domain_record key = {(hctx.hash & ~0xfULL) | 4ULL, BPF_CORE_READ(dir, i_sb, s_dev),
                                 BPF_CORE_READ(dir, i_ino)};
  changed(key, 0, 0);
}
SEC("kprobe") int entries_watch(struct pt_regs *args) {
  struct path *dir = (void *)BPF_CORE_READ(args, di);
  struct dentry *dentry = (void *)BPF_CORE_READ(args, si);
  path_watch(dir);
  entry_watch(dir ? BPF_CORE_READ(dir, dentry, d_inode) : 0, dentry);
  return watch(dentry, 8);
}
static __always_inline struct pi_domain_event *begin_target_event(struct pi_domain_state **out_state,
                                                                 int filter) {
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (!state)
    return 0;
  __u32 pid = (__u32)metadata_task(state);
  struct metadata_call *call = bpf_map_lookup_elem(&metadata_calls, &pid);
  if (!call || call->owner != owner || call->task != (__u64)bpf_get_current_task_btf() ||
      call->resolved)
    return 0;
  if (filter == 1 && (call->number == __NR_open || call->number == __NR_openat ||
                      call->number == __NR_openat2 || call->number == __NR_creat))
    return 0;
  if (filter == 2 && call->number != __NR_access && call->number != __NR_faccessat &&
      call->number != __NR_faccessat2)
    return 0;
  call->resolved = 1;
  *out_state = state;
  return metadata_begin(owner, call->id, PI_OPEN_FILE, state);
}
static __always_inline void emit_target_inode(struct inode *inode, int filter) {
  struct pi_domain_state *state = 0;
  struct pi_domain_event *event = inode ? begin_target_event(&state, filter) : 0;
  if (!event)
    return;
  struct pi_event_file head = event_inode(inode);
  __builtin_memcpy(event->bytes, &head, sizeof(head));
  event->size = sizeof(head);
  metadata_emit(event, state);
}
static __always_inline void emit_target_path(struct path *path) {
  struct pi_domain_state *state = 0;
  struct pi_domain_event *event = path ? begin_target_event(&state, 0) : 0;
  if (!event)
    return;
  struct pi_event_file head = event_inode(BPF_CORE_READ(path, dentry, d_inode));
  __builtin_memcpy(event->bytes, &head, sizeof(head));
  long n = bpf_d_path(path, (char *)event->bytes + sizeof(head), sizeof(event->bytes) - sizeof(head));
  if (n < 0)
    event->error = n;
  else
    event->size = sizeof(head) + n;
  metadata_emit(event, state);
}
SEC("fentry/security_path_truncate")
int path_truncate(unsigned long long *args) {
  emit_target_path((void *)args[0]);
  return path_watch((void *)args[0]);
}
SEC("fentry/security_path_chmod") int path_chmod(unsigned long long *args) {
  struct dentry *dentry = BPF_CORE_READ((struct path *)args[0], dentry);
  emit_target_inode(BPF_CORE_READ(dentry, d_inode), 1);
  return watch(dentry, 8);
}
SEC("fentry/security_path_chown") int path_chown(unsigned long long *args) {
  struct dentry *dentry = BPF_CORE_READ((struct path *)args[0], dentry);
  emit_target_inode(BPF_CORE_READ(dentry, d_inode), 1);
  return watch(dentry, 8);
}
SEC("fexit/filename_lookup") int lookup_target(unsigned long long *args) {
  __u64 result = 0;
  if (bpf_get_func_ret(args, &result) || (long)result != 0)
    return 0;
  struct path *resolved = (void *)args[3];
  emit_target_inode(resolved ? BPF_CORE_READ(resolved, dentry, d_inode) : 0, 2);
  return 0;
}
/* Imported names may predate observation and already have a mapped writer. */
SEC("fentry/security_path_rename") int path_rename(unsigned long long *args) {
  struct path *old_dir = (void *)args[0];
  struct dentry *old_dentry = (void *)args[1];
  struct path *new_dir = (void *)args[2];
  struct dentry *new_dentry = (void *)args[3];
  path_watch(old_dir);
  entry_watch(old_dir ? BPF_CORE_READ(old_dir, dentry, d_inode) : 0, old_dentry);
  watch(old_dentry, 32 | 8);
  path_watch(new_dir);
  entry_watch(new_dir ? BPF_CORE_READ(new_dir, dentry, d_inode) : 0, new_dentry);
  return watch(new_dentry, 8);
}
SEC("fentry/security_path_link") int path_link(unsigned long long *args) {
  struct path *new_dir = (void *)args[1];
  struct dentry *new_dentry = (void *)args[2];
  watch((void *)args[0], 32);
  entry_watch(new_dir ? BPF_CORE_READ(new_dir, dentry, d_inode) : 0, new_dentry);
  return path_watch(new_dir);
}
SEC("kprobe") int inodes_watch(struct pt_regs *args) {
  struct dentry *dentry = (void *)BPF_CORE_READ(args, si);
  emit_target_inode(BPF_CORE_READ(dentry, d_inode), 1);
  return watch(dentry, 8);
}
/* Kernel OverlayFS mutates upperdir via vfs_* without invoking security_path_* on upperdir. */
SEC("kprobe") int inode_entries_watch(struct pt_regs *args) {
  struct inode *dir = (void *)BPF_CORE_READ(args, di);
  struct dentry *dentry = (void *)BPF_CORE_READ(args, si);
  inode_watch(dir, 0);
  entry_watch(dir, dentry);
  return watch(dentry, 8);
}
SEC("fentry/security_inode_rename") int inode_rename(unsigned long long *args) {
  struct inode *old_dir = (void *)args[0];
  struct dentry *old_dentry = (void *)args[1];
  struct inode *new_dir = (void *)args[2];
  struct dentry *new_dentry = (void *)args[3];
  inode_watch(old_dir, 0);
  entry_watch(old_dir, old_dentry);
  watch(old_dentry, 32 | 8);
  inode_watch(new_dir, 0);
  entry_watch(new_dir, new_dentry);
  return watch(new_dentry, 8);
}
SEC("fentry/security_inode_link") int inode_link(unsigned long long *args) {
  struct inode *dir = (void *)args[1];
  struct dentry *new_dentry = (void *)args[2];
  watch((void *)args[0], 32);
  entry_watch(dir, new_dentry);
  return inode_watch(dir, 0);
}
SEC("fentry/file_modified") int modified_file(unsigned long long *args) {
  return file_watch((void *)args[0], 0);
}
struct mount_change {
  struct pi_domain_inode nodes[PI_DOMAIN_ANCESTORS];
  __u64 namespace;
  unsigned count;
  unsigned unknown;
};
struct {
  __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
  __uint(max_entries, 1);
  __type(key, __u32);
  __type(value, struct mount_change);
} mounts SEC(".maps");
struct mount_match {
  struct pi_domain_state *state;
  struct mount_change *change;
};
static long match_mount(unsigned long index, struct mount_match *match) {
  struct pi_domain_state *state = match->state;
  struct mount_change *change = match->change;
  if (index >= PI_DOMAIN_ANCESTORS || (index >= change->count && index >= state->ancestor_count))
    return 1;
  unsigned matched = 0;
  for (unsigned root = 0; root < PI_DOMAIN_ROOTS; root++) {
    if (root >= state->root_count)
      break;
    if (index < change->count && state->roots[root].device == change->nodes[index].device &&
        state->roots[root].inode == change->nodes[index].inode)
      matched = 1;
  }
  if (index < state->ancestor_count && change->count &&
      state->ancestors[index].device == change->nodes[0].device &&
      state->ancestors[index].inode == change->nodes[0].inode)
    matched = 1;
  if (matched)
    __sync_fetch_and_or(&state->uncertain, 128);
  return matched;
}
static long invalidate_mount(void *map, __u64 *id, struct pi_domain_state *state, void *context) {
  __u32 zero = 0;
  struct mount_change *change = bpf_map_lookup_elem(&mounts, &zero);
  if (!change || state->mount_namespace != change->namespace)
    return 0;
  if (change->unknown)
    __sync_fetch_and_or(&state->uncertain, 128);
  else {
    struct mount_match match = {state, change};
    bpf_loop(PI_DOMAIN_ANCESTORS, match_mount, &match, 0);
  }
  return 0;
}
static void mount_binding(struct dentry *entry) {
  struct inode *inode = BPF_CORE_READ(entry, d_inode);
  __u64 namespace =
      BPF_CORE_READ((struct task_struct *)bpf_get_current_task_btf(), nsproxy, mnt_ns, ns.inum);
  changed((struct pi_domain_record){(namespace << 32) | 3, BPF_CORE_READ(inode, i_sb, s_dev),
                                    BPF_CORE_READ(inode, i_ino)},
          8, 0);
}
static int mount_watch(struct dentry *entry) {
  mount_binding(entry);
  __u32 zero = 0;
  struct mount_change *change = bpf_map_lookup_elem(&mounts, &zero);
  if (!change)
    return 0;
  change->namespace =
      BPF_CORE_READ((struct task_struct *)bpf_get_current_task_btf(), nsproxy, mnt_ns, ns.inum);
  change->count = 0;
  change->unknown = 1;
  for (unsigned index = 0; index < PI_DOMAIN_ANCESTORS; index++) {
    if (!entry)
      break;
    struct inode *inode = BPF_CORE_READ(entry, d_inode);
    change->nodes[index] =
        (struct pi_domain_inode){BPF_CORE_READ(inode, i_sb, s_dev), BPF_CORE_READ(inode, i_ino)};
    change->count++;
    struct dentry *parent = BPF_CORE_READ(entry, d_parent);
    if (parent == entry) {
      change->unknown = 0;
      break;
    }
    entry = parent;
  }
  bpf_for_each_map_elem(&domains, invalidate_mount, NULL, 0);
  return 0;
}
SEC("fentry/security_sb_mount") int mount_path(unsigned long long *args) {
  return mount_watch(BPF_CORE_READ((struct path *)args[1], dentry));
}
static int mounted_watch(struct vfsmount *vfsmount) {
  if (!vfsmount)
    return 0;
  struct mount *mount = (void *)vfsmount - bpf_core_field_offset(struct mount, mnt);
  mount_binding(BPF_CORE_READ(vfsmount, mnt_root));
  return mount_watch(BPF_CORE_READ(mount, mnt_mountpoint));
}
SEC("fentry/security_sb_umount") int unmount_path(unsigned long long *args) {
  return mounted_watch((void *)args[0]);
}
SEC("fentry/security_move_mount")
int move_mount_path(unsigned long long *args) {
  mount_watch(BPF_CORE_READ((struct path *)args[0], dentry));
  return mount_watch(BPF_CORE_READ((struct path *)args[1], dentry));
}
SEC("raw_tp/sys_enter")
int namespace_change(struct bpf_raw_tracepoint_args *context) {
  unsigned long call = context->args[1];
  if (call != __NR_mount_setattr && call != __NR_pivot_root)
    return 0;
  struct pending_write *pending = pending_write(bpf_get_current_pid_tgid());
  struct pi_version_clock *clock = version_clock();
  if (!pending || !clock)
    return 0;
  struct pi_domain_record key = {2, 0,
      BPF_CORE_READ((struct task_struct *)bpf_get_current_task_btf(), nsproxy, mnt_ns, ns.inum)};
  struct pi_object_version *object = write_version(&key, clock->memfd_device);
  if (!object) {
    __sync_fetch_and_or(&clock->lost, 128);
    return 0;
  }
  pending->mount_key = key;
  __sync_fetch_and_add(&object->active, 1);
  __sync_fetch_and_add(&clock->active, 1);
  __sync_fetch_and_add(&clock->version, 1);
  return 0;
}
SEC("fexit/user_path_at") int resolved_mount_path(unsigned long long *args) {
  __u64 task = bpf_get_current_pid_tgid();
  struct pending_write *pending = bpf_map_lookup_elem(&writing, &task);
  if (pending && pending->mount_key.second && !args[4]) {
    pending->mount_paths++;
    return mount_watch(BPF_CORE_READ((struct path *)args[3], dentry));
  }
  return 0;
}

struct complete_ctx {
  struct pending_write *pending;
  struct pi_version_clock *clock;
  int asynchronous;
  unsigned remaining;
};
static long complete_object_slot(unsigned long index, struct complete_ctx *ctx) {
  if (index >= PI_DOMAIN_PENDING_OBJECTS)
    return 1;
  struct pending_write *pending = ctx->pending;
  if (!pending->objects[index].second)
    return 0;
  struct pi_object_version *object = stored_version(pending->objects[index]);
  if (object) {
    if (ctx->asynchronous && !(pending->slot_flags[index] & PI_SLOT_ASYNC_ONLY)) {
      ctx->remaining++;
      return 0;
    }
    __u64 next = __sync_fetch_and_add(&ctx->clock->version, 1) + 1;
    advance(&object->version, next, ctx->clock);
    if (!(pending->slot_flags[index] & PI_SLOT_ATIME_ONLY))
      advance(&object->non_atime_version, next, ctx->clock);
    if (pending->slot_flags[index] & PI_SLOT_BINDING) {
      advance(&object->binding, next, ctx->clock);
      __sync_fetch_and_sub(&object->binding_active, 1);
    }
    __sync_fetch_and_sub(&object->active, 1);
    __sync_fetch_and_sub(&ctx->clock->active, 1);
    pending->objects[index] = (struct pi_domain_record){};
    pending->slot_flags[index] = 0;
  } else {
    __sync_fetch_and_or(&ctx->clock->lost, 8);
  }
  return 0;
}
static void completed(int asynchronous, long result) {
  __u64 task = bpf_get_current_pid_tgid();
  struct pending_write *pending = bpf_map_lookup_elem(&writing, &task);
  struct pi_version_clock *clock = version_clock();
  if (pending && clock) {
    if (pending->mount_key.second) {
      struct pi_object_version *object = stored_version(pending->mount_key);
      __u64 next = __sync_fetch_and_add(&clock->version, 1) + 1;
      if (object) {
        if (result >= 0 && !pending->mount_paths) {
          advance(&object->version, next, clock);
          advance(&object->non_atime_version, next, clock);
        }
        __sync_fetch_and_sub(&object->active, 1);
        __sync_fetch_and_sub(&clock->active, 1);
      } else
        __sync_fetch_and_or(&clock->lost, 128);
      pending->mount_key = (struct pi_domain_record){};
    }
    struct complete_ctx ctx = {pending, clock, asynchronous, 0};
    bpf_loop(PI_DOMAIN_PENDING_OBJECTS, complete_object_slot, &ctx, 0);
    if (!ctx.remaining)
      bpf_map_delete_elem(&writing, &task);
  }
}
SEC("raw_tp/sched_process_exit") int task_exit(void *context) {
  completed(0, -1);
  return 0;
}
SEC("raw_tp/sys_exit") int observe(struct bpf_raw_tracepoint_args *context) {
  completed(0, (long)context->args[1]);
  unsigned long call = BPF_CORE_READ((struct pt_regs *)context->args[0], orig_ax);
  if (call != __NR_getpid && call != __NR_getppid && call != __NR_gettid &&
      call != __NR_getpgrp && call != __NR_getsid && call != __NR_getpgid)
    return 0;
  __u64 owner = 0;
  struct pi_domain_state *state = metadata_state(&owner);
  if (!state)
    return 0;
  struct pi_domain_event *event = metadata_begin(owner, next_file(), 12, state);
  if (!event)
    return 0;
  struct {
    __u64 number;
    __s64 result;
  } result = {call, context->args[1]};
  __builtin_memcpy(event->bytes, &result, sizeof(result));
  event->size = sizeof(result);
  metadata_emit(event, state);
  return 0;
}
char LICENSE[] SEC("license") = "GPL";

#else
#include <bpf/bpf.h>
#include <bpf/btf.h>
#include <bpf/libbpf.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <grp.h>
#include <limits.h>
#include <linux/capability.h>
#include <linux/magic.h>
#include <poll.h>
#include <pwd.h>
#include <sched.h>
#include <signal.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/mount.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/sysmacros.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#ifndef SYS_open_tree
#define SYS_open_tree 428
#endif
#ifndef SYS_move_mount
#define SYS_move_mount 429
#endif
#ifndef SYS_fsopen
#define SYS_fsopen 430
#endif
#ifndef SYS_fsconfig
#define SYS_fsconfig 431
#endif
#ifndef SYS_fsmount
#define SYS_fsmount 432
#endif
#ifndef SYS_mount_setattr
#define SYS_mount_setattr 442
#endif
#ifndef OPEN_TREE_CLONE
#define OPEN_TREE_CLONE 1
#endif
#ifndef OPEN_TREE_CLOEXEC
#define OPEN_TREE_CLOEXEC O_CLOEXEC
#endif
#ifndef AT_RECURSIVE
#define AT_RECURSIVE 0x8000
#endif
#ifndef MOVE_MOUNT_F_EMPTY_PATH
#define MOVE_MOUNT_F_EMPTY_PATH 0x00000004
#endif
#ifndef FSOPEN_CLOEXEC
#define FSOPEN_CLOEXEC 0x00000001
#endif
#ifndef FSCONFIG_SET_FLAG
#define FSCONFIG_SET_FLAG 0
#endif
#ifndef FSCONFIG_SET_STRING
#define FSCONFIG_SET_STRING 1
#endif
#ifndef FSCONFIG_CMD_CREATE
#define FSCONFIG_CMD_CREATE 6
#endif
#ifndef FSMOUNT_CLOEXEC
#define FSMOUNT_CLOEXEC 0x00000001
#endif
#ifndef MOUNT_ATTR_RDONLY
#define MOUNT_ATTR_RDONLY 0x00000001
#endif
#ifndef MOUNT_ATTR_NOATIME
#define MOUNT_ATTR_NOATIME 0x00000010
#endif
#ifndef MOUNT_ATTR__ATIME
#define MOUNT_ATTR__ATIME 0x00000070
#endif
#ifndef XFS_SUPER_MAGIC
#define XFS_SUPER_MAGIC 0x58465342
#endif
#ifndef BTRFS_SUPER_MAGIC
#define BTRFS_SUPER_MAGIC 0x9123683e
#endif
#ifndef F2FS_SUPER_MAGIC
#define F2FS_SUPER_MAGIC 0xf2f52010
#endif
struct pi_mount_attr {
  uint64_t attr_set;
  uint64_t attr_clr;
  uint64_t propagation;
  uint64_t userns_fd;
};

#ifndef PI_DOMAIN_BUILD
#error PI_DOMAIN_BUILD must identify both collector sources and the protocol
#endif
#ifndef PI_DOMAIN_SERVER_BACKLOG
#define PI_DOMAIN_SERVER_BACKLOG 128
#endif
#define PI_NS_MAX_OVERLAYS 8

struct domain {
  uint64_t id;
  uint64_t cgroup;
  uint64_t watched;
  pid_t owner;
  int observing;
  int killed;
  int trace;
  /* Stored as fd + 1 so zero-initialization keeps them cleanly closed. */
  int notify_tx;
  int notify_armed;
  int kill_events_fd;
  unsigned char *events;
  uint64_t event_bytes;
  uint64_t event_read;
  uint64_t event_count;
  uint64_t event_lost;
  char path[PATH_MAX];
  int ns_metadata_loaded;
  uid_t ns_owner_uid;
  struct pi_stat_proj_key *stat_proj_keys;
  size_t stat_proj_count;
  size_t stat_proj_cap;
  struct pi_dev_proj_key *dev_proj_keys;
  size_t dev_proj_count;
  size_t dev_proj_cap;
  char ns_work_roots[PI_NS_MAX_OVERLAYS][PATH_MAX];
  unsigned ns_work_count;
};
static struct domain groups[PI_DOMAIN_LIMIT];
struct overlay_mount {
  uint64_t id;
  char merged[PATH_MAX];
  char work[PATH_MAX];
};
static struct overlay_mount overlays[PI_DOMAIN_LIMIT];
static uint64_t overlay_sequence;
static int domain_map = -1;
static int membership_map = -1;
static int version_map = -1;
static int mount_version_map = -1;
static int overflow_map = -1;
static int entry_version_map = -1;
static uint64_t memfd_device;
static int read_version(struct pi_domain_record key, struct pi_object_version *object) {
  unsigned bucket = version_bucket(key, memfd_device);
  struct pi_object_version spill;
  int table = key.type == 1
                  ? version_map
                  : ((key.type & 0xfULL) == 4ULL ? entry_version_map : mount_version_map);
  *object = (struct pi_object_version){};
  if (table < 0) {
    errno = EINVAL;
    return -1;
  }
  if (bpf_map_lookup_elem(table, &key, object) && errno != ENOENT) return -1;
  if (bpf_map_lookup_elem(overflow_map, &bucket, &spill)) return -1;
  if (spill.version > object->version) object->version = spill.version;
  if (spill.non_atime_version > object->non_atime_version) object->non_atime_version = spill.non_atime_version;
  if (spill.binding > object->binding) object->binding = spill.binding;
  object->uncertain |= spill.uncertain;
  object->active |= spill.active;
  object->binding_active |= spill.binding_active;
  return 0;
}
static int clock_map = -1;
static int metadata_call_map = -1;
static int stat_projection_map = -1;
static int dev_projection_map = -1;
static uint64_t domain_sequence;
static int unknown_call_map = -1;
static struct bpf_program *input_query;
static char group_root[128];
static char group_app[144];
static char deny_dir_path[PATH_MAX];
static char deny_file_path[PATH_MAX];
static int cpu_control_enabled;
static int io_control_enabled;
static int pids_control_enabled;
#define PI_STR_INNER(x) #x
#define PI_STR(x) PI_STR_INNER(x)
static const char PI_DOMAIN_NORMAL_CPU_WEIGHT[] = PI_STR(PI_DOMAIN_NORMAL_WEIGHT);
static const char PI_DOMAIN_SPECULATION_CPU_WEIGHT[] = PI_STR(PI_DOMAIN_SPECULATION_WEIGHT);
static const char PI_DOMAIN_NORMAL_IO_WEIGHT[] = "default " PI_STR(PI_DOMAIN_NORMAL_WEIGHT);
static const char PI_DOMAIN_SPECULATION_IO_WEIGHT[] = "default " PI_STR(PI_DOMAIN_SPECULATION_WEIGHT);
static volatile sig_atomic_t stopped;
static void stop(int signal) {
  stopped = signal;
}

static int read_cgroup_populated(const char *directory, unsigned long long *populated) {
  char path[PATH_MAX];
  char line[256];
  if (snprintf(path, sizeof(path), "%s/cgroup.events", directory) >= (int)sizeof(path))
    return -1;
  FILE *file = fopen(path, "re");
  if (!file) {
    if (errno == ENOENT) {
      *populated = 0;
      return 0;
    }
    return -1;
  }
  int found = 0;
  while (fgets(line, sizeof(line), file)) {
    if (sscanf(line, "populated %llu", populated) == 1) {
      found = 1;
      break;
    }
  }
  fclose(file);
  return found ? 0 : -1;
}

static int write_value(const char *directory, const char *name, const char *value) {
  char path[PATH_MAX];
  if (snprintf(path, sizeof(path), "%s/%s", directory, name) >= (int)sizeof(path))
    return EINVAL;
  int file = open(path, O_WRONLY | O_CLOEXEC);
  if (file < 0)
    return errno;
  ssize_t length = (ssize_t)strlen(value);
  ssize_t written;
  do {
    written = write(file, value, (size_t)length);
  } while (written < 0 && errno == EINTR);
  int error = written == length ? 0 : errno ? errno : EIO;
  close(file);
  return error;
}

static int read_cgroup_stats(const char *directory, unsigned long long *usage_usec, unsigned long long *pids_current) {
  char path[PATH_MAX];
  char line[256];
  if (snprintf(path, sizeof(path), "%s/cpu.stat", directory) >= (int)sizeof(path))
    return -1;
  FILE *cpu_file = fopen(path, "re");
  if (!cpu_file)
    return -1;
  int found_usage = 0;
  while (fgets(line, sizeof(line), cpu_file)) {
    if (sscanf(line, "usage_usec %llu", usage_usec) == 1) {
      found_usage = 1;
      break;
    }
  }
  fclose(cpu_file);
  if (!found_usage)
    return -1;
  if (snprintf(path, sizeof(path), "%s/pids.current", directory) >= (int)sizeof(path))
    return -1;
  FILE *pids_file = fopen(path, "re");
  if (!pids_file)
    return -1;
  int found_pids = fscanf(pids_file, "%llu", pids_current) == 1;
  fclose(pids_file);
  return found_pids ? 0 : -1;
}

static int apply_domain_weight(const char *directory, int low_priority) {
  int weight_err = 0;
  if (cpu_control_enabled) {
    weight_err = write_value(directory, "cpu.weight",
                             low_priority ? PI_DOMAIN_SPECULATION_CPU_WEIGHT : PI_DOMAIN_NORMAL_CPU_WEIGHT);
    if (weight_err == ENOENT)
      weight_err = 0;
  }
  if (io_control_enabled)
    (void)write_value(directory, "io.weight",
                      low_priority ? PI_DOMAIN_SPECULATION_IO_WEIGHT : PI_DOMAIN_NORMAL_IO_WEIGHT);
  return weight_err;
}

static int descendant(pid_t pid, pid_t owner) {
  for (unsigned depth = 0; depth < PI_DOMAIN_PARENT_DEPTH && pid > 1; depth++) {
    if (pid == owner)
      return 1;
    char path[64];
    char line[256];
    snprintf(path, sizeof(path), "/proc/%d/status", pid);
    FILE *file = fopen(path, "re");
    if (!file)
      return 0;
    int parent = 0;
    while (fgets(line, sizeof(line), file))
      if (sscanf(line, "PPid:%d", &parent) == 1)
        break;
    fclose(file);
    if (parent == pid)
      return 0;
    pid = parent;
  }
  return 0;
}

static int producing(pid_t pid) {
  char path[64];
  char line[PATH_MAX + 64];
  snprintf(path, sizeof(path), "/proc/%d/cgroup", pid);
  FILE *file = fopen(path, "re");
  if (!file)
    return -1;
  int answer = -1;
  while (fgets(line, sizeof(line), file))
    if (!strncmp(line, "0::", 3)) {
      const char *root = group_root + strlen("/sys/fs/cgroup");
      size_t root_len = strlen(root);
      answer = !strncmp(line + 3, root, root_len) && !strncmp(line + 3 + root_len, "/domain-", 8);
      break;
    }
  fclose(file);
  return answer;
}

static int remove_group(const char *path, const char *destination) {
  for (unsigned attempt = 0;; attempt++) {
    if (destination) {
      char members[PATH_MAX + 16];
      char pid[32];
      snprintf(members, sizeof(members), "%s/cgroup.procs", path);
      FILE *tasks = fopen(members, "re");
      if (!tasks)
        return errno == ENOENT ? 0 : errno;
      int error = 0;
      while (!error && fgets(pid, sizeof(pid), tasks)) {
        error = write_value(destination, "cgroup.procs", pid);
        if (error == ESRCH)
          error = 0;
      }
      if (!error && ferror(tasks))
        error = EIO;
      fclose(tasks);
      if (error)
        return error;
    }
    if (!rmdir(path) || errno == ENOENT)
      return 0;
    if (errno != EBUSY || attempt == 100)
      return errno;
    usleep(PI_DOMAIN_RETIRE_POLL_US);
  }
}

static void clear_dir_tree(int dirfd, int depth);

static int retire(struct domain *group, struct ring_buffer *events) {
  if (!group->id)
    return 0;
  if (events)
    (void)ring_buffer__consume(events);
  if (bpf_map_delete_elem(domain_map, &group->id) && errno != ENOENT)
    return errno;
  if (bpf_map_delete_elem(membership_map, &group->cgroup) && errno != ENOENT)
    return errno;
  /* The observer borrows the Actor tree. Returning it to the application's
   * parent domain must not cancel a native background process. */
  int error = write_value(group->path, group->observing ? "cgroup.freeze" : "cgroup.kill", "1");
  if (error && error != ENOENT)
    return error;
  if ((error = remove_group(group->path, group->observing ? group_app : NULL))) {
    if (group->observing)
      (void)write_value(group->path, "cgroup.freeze", "0");
    return error;
  }
  if (events)
    (void)ring_buffer__consume(events);
  if (stat_projection_map >= 0 && group->stat_proj_keys) {
    size_t i = 0;
    while (i < group->stat_proj_count) {
      __u32 count = group->stat_proj_count - i > 65536 ? 65536 : (__u32)(group->stat_proj_count - i);
      if (bpf_map_delete_batch(stat_projection_map, group->stat_proj_keys + i, &count, NULL) == 0 && count > 0) {
        i += count;
        continue;
      }
      break;
    }
    for (; i < group->stat_proj_count; i++)
      (void)bpf_map_delete_elem(stat_projection_map, &group->stat_proj_keys[i]);
    free(group->stat_proj_keys);
  }
  if (dev_projection_map >= 0 && group->dev_proj_keys) {
    for (size_t i = 0; i < group->dev_proj_count; i++)
      (void)bpf_map_delete_elem(dev_projection_map, &group->dev_proj_keys[i]);
    free(group->dev_proj_keys);
  }
  for (unsigned i = 0; i < group->ns_work_count; i++) {
    int workfd = open(group->ns_work_roots[i], O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (workfd >= 0) {
      struct stat st;
      if (!fstat(workfd, &st) && S_ISDIR(st.st_mode) && st.st_uid == group->ns_owner_uid)
        clear_dir_tree(workfd, 0);
      close(workfd);
    }
    if (events)
      (void)ring_buffer__consume(events);
  }
  /* metadata_calls carries owner in its value, unknown_calls in its key. */
  const int maps[] = {metadata_call_map, unknown_call_map};
  for (unsigned map = 0; map < 2; map++) {
    int file = maps[map];
    int have = 0;
    union {
      uint32_t pid;
      struct unknown_key unknown;
    } key = {}, next = {};
    uint64_t value[16];
    for (unsigned count = 0; count < PI_DOMAIN_RECORDS; count++) {
      if (bpf_map_get_next_key(file, have ? &key : NULL, &next))
        break;
      int owned = map == 1 ? next.unknown.owner == group->id :
                  !bpf_map_lookup_elem(file, &next, value) && value[0] == group->id;
      if (owned)
        bpf_map_delete_elem(file, &next);
      else {
        key = next;
        have = 1;
      }
    }
  }
  if (group->kill_events_fd)
    close(group->kill_events_fd - 1);
  if (group->notify_tx)
    close(group->notify_tx - 1);
  if (group->events)
    munmap(group->events, PI_DOMAIN_TRACE_BYTES);
  if (group->trace >= 0)
    close(group->trace);
  memset(group, 0, sizeof(*group));
  return 0;
}

static void domain_notify(struct domain *group, unsigned char signal) {
  if (!group->notify_tx)
    return;
  if (signal == 1) {
    if (group->notify_armed)
      return;
    group->notify_armed = 1;
  }
  ssize_t rc = send(group->notify_tx - 1, &signal, 1, MSG_DONTWAIT | MSG_NOSIGNAL);
  if (rc < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
    close(group->notify_tx - 1);
    group->notify_tx = 0;
    group->notify_armed = 0;
  }
}

static int metadata_record(void *context, void *data, size_t bytes) {
  (void)context;
  struct pi_domain_event *event = data;
  if (bytes < 48 || bytes != 48 + event->size || event->size > sizeof(event->bytes))
    return -EPROTO;
  for (unsigned index = 0; index < PI_DOMAIN_LIMIT; index++) {
    struct domain *group = &groups[index];
    if (group->id != event->owner)
      continue;
    size_t length = (bytes + 7) & ~(size_t)7;
    uint64_t used = group->event_bytes - group->event_read;
    if (!group->events || used > PI_DOMAIN_TRACE_BYTES || length > PI_DOMAIN_TRACE_BYTES - used) {
      group->event_lost = 1;
      group->event_count++;
      domain_notify(group, 1);
      return 0;
    }
    size_t pos = (size_t)(group->event_bytes % PI_DOMAIN_TRACE_BYTES);
    size_t first = PI_DOMAIN_TRACE_BYTES - pos;
    if (bytes <= first) {
      memcpy(group->events + pos, event, bytes);
    } else {
      memcpy(group->events + pos, event, first);
      memcpy(group->events, (const unsigned char *)event + first, bytes - first);
    }
    group->event_bytes += length;
    group->event_count++;
    if (!group->observing || event->kind == PI_EXIT || event->kind == PI_EXEC)
      domain_notify(group, 1);
    return 0;
  }
  return 0;
}

static int metadata_open(struct domain *group, int speculative, struct pi_domain_state *state) {
  if (group->events)
    return EALREADY;
  int error = 0;
  int writable = memfd_create("pi-execution-records", MFD_CLOEXEC | MFD_ALLOW_SEALING);
  char descriptor[64];
  if (writable < 0 || ftruncate(writable, PI_DOMAIN_TRACE_BYTES)) {
    error = errno;
    goto done;
  }
  void *mapped = mmap(NULL, PI_DOMAIN_TRACE_BYTES, PROT_READ | PROT_WRITE, MAP_SHARED, writable, 0);
  if (mapped == MAP_FAILED) {
    error = errno;
    goto done;
  }
  group->events = mapped;
  if (fcntl(writable, F_ADD_SEALS,
            F_SEAL_SEAL | F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_FUTURE_WRITE)) {
    error = errno;
    goto done;
  }
  snprintf(descriptor, sizeof(descriptor), "/proc/self/fd/%d", writable);
  group->trace = open(descriptor, O_RDONLY | O_CLOEXEC);
  if (group->trace < 0) {
    error = errno;
    goto done;
  }
  group->observing = !speculative;
  if (group->observing)
    (void)apply_domain_weight(group->path, 0);
  state->recording = speculative ? 1 : 2;
  if (bpf_map_update_elem(domain_map, &group->id, state, BPF_EXIST))
    error = errno;
done:
  if (writable >= 0)
    close(writable);
  if (error) {
    if (group->trace >= 0) {
      close(group->trace);
      group->trace = -1;
    }
    if (group->events) {
      munmap(group->events, PI_DOMAIN_TRACE_BYTES);
      group->events = NULL;
    }
  }
  return error;
}

static int iterate_files(unsigned target, struct bpf_program *query, void *record, size_t size,
                         int (*visit)(void *, void *), void *context) {
  union bpf_iter_link_info info = {.task.tid = target};
  LIBBPF_OPTS(bpf_iter_attach_opts, options, .link_info = &info, .link_info_len = sizeof(info));
  struct bpf_link *link = bpf_program__attach_iter(query, &options);
  int error = (int)-libbpf_get_error(link);
  if (error)
    return error;
  int iterator = bpf_iter_create(bpf_link__fd(link));
  if (iterator < 0)
    error = errno;
  for (unsigned count = 0; !error && count < PI_DOMAIN_RECORDS; count++) {
    ssize_t bytes;
    do {
      bytes = read(iterator, record, size);
    } while (bytes < 0 && errno == EINTR);
    if (!bytes)
      break;
    if (bytes != (ssize_t)size) {
      error = bytes < 0 ? errno : EPROTO;
      break;
    }
    int result = visit(record, context);
    if (result) {
      error = result < 0 ? -result : 0;
      break;
    }
    if (count + 1 == PI_DOMAIN_RECORDS)
      error = EOVERFLOW;
  }
  if (iterator >= 0)
    close(iterator);
  bpf_link__destroy(link);
  return error;
}
struct input_inspection {
  struct pi_domain_packet *message;
  unsigned found;
};
static int inspected_input(void *record, void *context) {
  struct pi_domain_admission *current = record;
  struct input_inspection *inspection = context;
  struct pi_domain_packet *message = inspection->message;
  for (unsigned index = 0; index < message->count; index += 3) {
    if (message->values[index] != current->descriptor)
      continue;
    dev_t device = makedev(current->device >> 20, current->device & 0xfffff);
    if (message->values[index + 1] != device || message->values[index + 2] != current->inode ||
        (current->filesystem != EXT4_SUPER_MAGIC && current->filesystem != TMPFS_MAGIC &&
         current->filesystem != XFS_SUPER_MAGIC && current->filesystem != BTRFS_SUPER_MAGIC &&
         current->filesystem != F2FS_SUPER_MAGIC) ||
        ((current->mode & 0170000) == 0100000 &&
         (current->writers > 0 || current->mappings || current->direct_io)) ||
        (current->inode_lock & 1))
      return -EAGAIN;
    struct pi_domain_record key = {1, current->device, current->inode};
    struct pi_object_version object = {0};
    if (read_version(key, &object))
      return -errno;
    /* These flags describe possible writers, not permanent taint. The current
     * census closes them without erasing the event that invalidates older
     * views. */
    if (object.active || (object.uncertain & ~(4U | 16U | 32U)))
      return -EAGAIN;
    inspection->found++;
  }
  return inspection->found == message->count / 3;
}

static int validate_overlay_dir(const char *path, uid_t uid, int require_owner,
                                struct stat *info) {
  if (!path || path[0] != '/' || strlen(path) >= PATH_MAX)
    return EINVAL;
  for (const char *p = path; *p; p++)
    if (*p == ',' || *p == ':' || *p == '\n' || *p == '\r')
      return EINVAL;
  char canonical[PATH_MAX];
  if (!realpath(path, canonical) || strcmp(canonical, path) != 0)
    return EINVAL;
  if (lstat(path, info))
    return errno;
  if (!S_ISDIR(info->st_mode))
    return ENOTDIR;
  if (require_owner && info->st_uid != uid)
    return EACCES;
  return 0;
}

static void clear_dir_tree(int dirfd, int depth) {
  if (depth >= 16)
    return;
  int dupfd = dup(dirfd);
  if (dupfd < 0)
    return;
  DIR *dir = fdopendir(dupfd);
  if (!dir) {
    close(dupfd);
    return;
  }
  struct dirent *ent;
  while ((ent = readdir(dir))) {
    if (!strcmp(ent->d_name, ".") || !strcmp(ent->d_name, ".."))
      continue;
    struct stat st;
    if (fstatat(dirfd, ent->d_name, &st, AT_SYMLINK_NOFOLLOW))
      continue;
    if (S_ISDIR(st.st_mode)) {
      int child = openat(dirfd, ent->d_name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
      if (child >= 0) {
        clear_dir_tree(child, depth + 1);
        close(child);
      }
      (void)unlinkat(dirfd, ent->d_name, AT_REMOVEDIR);
    } else {
      (void)unlinkat(dirfd, ent->d_name, 0);
    }
  }
  closedir(dir);
}

static int retire_overlay(struct overlay_mount *slot, uid_t owner_uid) {
  if (!slot->id)
    return 0;
  int umount_err = 0;
  if (umount2(slot->merged, 0)) {
    if (errno == EBUSY) {
      if (umount2(slot->merged, MNT_DETACH) && errno != EINVAL && errno != ENOENT)
        umount_err = errno;
    } else if (errno != EINVAL && errno != ENOENT) {
      umount_err = errno;
    }
  }
  int workfd = open(slot->work, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (workfd >= 0) {
    struct stat st;
    if (!fstat(workfd, &st) && S_ISDIR(st.st_mode) && st.st_uid == owner_uid)
      clear_dir_tree(workfd, 0);
    close(workfd);
  }
  memset(slot, 0, sizeof(*slot));
  return umount_err;
}

static int path_is_under(const char *root, const char *path) {
  size_t len = strlen(root);
  if (!len || strncmp(path, root, len) != 0)
    return 0;
  return path[len] == '\0' || path[len] == '/';
}

static int write_exact_file(const char *path, const char *text) {
  int fd = open(path, O_WRONLY | O_CLOEXEC);
  if (fd < 0)
    return errno;
  size_t len = strlen(text);
  ssize_t n;
  do {
    n = write(fd, text, len);
  } while (n < 0 && errno == EINTR);
  int err = (n == (ssize_t)len) ? 0 : (errno ? errno : EIO);
  close(fd);
  return err;
}

static int mkdir_p_under(const char *base, const char *target, uid_t uid, gid_t gid) {
  if (!path_is_under(base, target))
    return EINVAL;
  char buf[PATH_MAX];
  if (snprintf(buf, sizeof(buf), "%s", target) >= (int)sizeof(buf))
    return ENAMETOOLONG;
  size_t base_len = strlen(base);
  for (size_t i = base_len; ; i++) {
    if (buf[i] == '/' || buf[i] == '\0') {
      char saved = buf[i];
      if (i > base_len) {
        buf[i] = '\0';
        struct stat st;
        if (lstat(buf, &st) != 0) {
          if (errno != ENOENT)
            return errno;
          if (mkdir(buf, 0755) && errno != EEXIST)
            return errno;
          if (chown(buf, uid, gid))
            return errno;
        } else if (!S_ISDIR(st.st_mode)) {
          return ENOTDIR;
        } else if (st.st_uid != uid) {
          return EACCES;
        }
        buf[i] = saved;
      }
      if (saved == '\0')
        break;
    }
  }
  return 0;
}

static void record_ns_work_root(struct domain *group, const char *work) {
  for (unsigned i = 0; i < group->ns_work_count; i++)
    if (!strcmp(group->ns_work_roots[i], work))
      return;
  if (group->ns_work_count < PI_NS_MAX_OVERLAYS)
    snprintf(group->ns_work_roots[group->ns_work_count++], PATH_MAX, "%s", work);
}

static int domain_add_dev_proj(struct domain *group, uint64_t dev, uint64_t host_dev) {
  if (dev_projection_map < 0 || dev == host_dev)
    return 0;
  struct pi_dev_proj_key key = {.owner = group->id, .dev = dev};
  if (bpf_map_update_elem(dev_projection_map, &key, &host_dev, BPF_ANY))
    return errno;
  for (size_t i = 0; i < group->dev_proj_count; i++)
    if (group->dev_proj_keys[i].dev == dev)
      return 0;
  if (group->dev_proj_count == group->dev_proj_cap) {
    size_t next = group->dev_proj_cap ? group->dev_proj_cap * 2 : 16;
    struct pi_dev_proj_key *grown = realloc(group->dev_proj_keys, next * sizeof(*grown));
    if (!grown)
      return ENOMEM;
    group->dev_proj_keys = grown;
    group->dev_proj_cap = next;
  }
  group->dev_proj_keys[group->dev_proj_count++] = key;
  return 0;
}

static int domain_add_stat_proj(struct domain *group, const struct pi_stat_proj_key *key,
                                const struct pi_stat_proj_val *val) {
  if (stat_projection_map < 0)
    return 0;
  if (bpf_map_update_elem(stat_projection_map, key, val, BPF_ANY))
    return errno;
  if (group->stat_proj_count == group->stat_proj_cap) {
    size_t next = group->stat_proj_cap ? group->stat_proj_cap * 2 : 256;
    struct pi_stat_proj_key *grown = realloc(group->stat_proj_keys, next * sizeof(*grown));
    if (!grown)
      return ENOMEM;
    group->stat_proj_keys = grown;
    group->stat_proj_cap = next;
  }
  group->stat_proj_keys[group->stat_proj_count++] = *key;
  return 0;
}

static void split_ns(int64_t ns, long long *sec_out, unsigned int *nsec_out) {
  long long sec = ns / 1000000000LL;
  long long rem = ns % 1000000000LL;
  if (rem < 0) {
    sec--;
    rem += 1000000000LL;
  }
  *sec_out = sec;
  *nsec_out = (unsigned int)rem;
}

static uint64_t read_le64(const unsigned char *p) {
  uint64_t v = 0;
  memcpy(&v, p, sizeof(v));
  return v;
}

static uint32_t read_le32(const unsigned char *p) {
  uint32_t v = 0;
  memcpy(&v, p, sizeof(v));
  return v;
}

static int load_pimd_metadata(struct domain *group, const char *path, uid_t uid) {
  int fd = open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
  if (fd < 0)
    return errno;
  struct stat st;
  if (fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_uid != uid) {
    int err = errno ? errno : EACCES;
    close(fd);
    return err;
  }
  unsigned char header[32];
  if (st.st_size < 32 || pread(fd, header, 32, 0) != 32) {
    close(fd);
    return EINVAL;
  }
  static const unsigned char magic[8] = {0x50, 0x49, 0x4d, 0x44, 0x01, 0x00, 0x00, 0x00};
  if (memcmp(header, magic, 8) != 0) {
    close(fd);
    return EINVAL;
  }
  uint32_t count = read_le32(header + 8);
  uint32_t default_file_policy = header[12];
  uint32_t default_dir_policy = header[13];
  uint64_t default_dev = read_le64(header + 16);
  uint64_t default_blksize = read_le64(header + 24);
  if ((uint64_t)st.st_size < 32ULL + (uint64_t)count * 289ULL ||
      count > PI_DOMAIN_VERSION_RECORDS) {
    close(fd);
    return ENOSPC;
  }
  size_t total = (size_t)count * 289;
  unsigned char *buf = total ? malloc(total) : NULL;
  if (total && !buf) {
    close(fd);
    return ENOMEM;
  }
  size_t got = 0;
  while (got < total) {
    ssize_t n = pread(fd, buf + got, total - got, (off_t)(32 + got));
    if (n <= 0) {
      free(buf);
      close(fd);
      return EIO;
    }
    got += (size_t)n;
  }
  close(fd);
  int err = 0;
  uint64_t first_src_dev = 0;
  struct pi_stat_proj_key *keys = count ? malloc((size_t)count * sizeof(*keys)) : NULL;
  struct pi_stat_proj_val *vals = count ? malloc((size_t)count * sizeof(*vals)) : NULL;
  if (count && (!keys || !vals)) {
    free(keys);
    free(vals);
    free(buf);
    return ENOMEM;
  }
  for (uint32_t i = 0; i < count; i++) {
    const unsigned char *row = buf + (size_t)i * 289;
    const unsigned char *phys = row;
    const unsigned char *src = row + 144;
    if (!first_src_dev)
      first_src_dev = read_le64(src + 0);
    unsigned char tag = row[288];
    uint64_t phys_dev = (tag == 0x80 || tag == 0x81) ? default_dev : read_le64(phys + 0);
    uint64_t phys_blk = (tag == 0x80 || tag == 0x81) ? default_blksize : read_le64(phys + 64);
    uint32_t policy = tag == 0x80 ? default_file_policy : tag == 0x81 ? default_dir_policy : tag;
    keys[i] = (struct pi_stat_proj_key){
        .owner = group->id,
        .dev = phys_dev,
        .ino = read_le64(phys + 8),
    };
    vals[i] = (struct pi_stat_proj_val){
        .src_dev = read_le64(src + 0),
        .src_ino = read_le64(src + 8),
        .src_nlink = read_le64(src + 24),
        .phys_nlink = read_le64(phys + 24),
        .src_mode = (unsigned int)read_le64(src + 16),
        .phys_mode = (unsigned int)read_le64(phys + 16),
        .src_uid = (unsigned int)read_le64(src + 32),
        .phys_uid = (unsigned int)read_le64(phys + 32),
        .src_gid = (unsigned int)read_le64(src + 40),
        .phys_gid = (unsigned int)read_le64(phys + 40),
        .src_rdev = read_le64(src + 48),
        .phys_rdev = read_le64(phys + 48),
        .src_size = read_le64(src + 56),
        .phys_size = read_le64(phys + 56),
        .src_blksize = read_le64(src + 64),
        .phys_blksize = phys_blk,
        .src_blocks = read_le64(src + 72),
        .phys_blocks = read_le64(phys + 72),
        .src_atime_ns = (long long)read_le64(src + 80),
        .phys_atime_ns = (long long)read_le64(phys + 80),
        .src_mtime_ns = (long long)read_le64(src + 96),
        .phys_mtime_ns = (long long)read_le64(phys + 96),
        .src_ctime_ns = (long long)read_le64(src + 112),
        .phys_ctime_ns = (long long)read_le64(phys + 112),
        .atime_policy = policy,
    };
    split_ns(vals[i].src_atime_ns, &vals[i].src_atime_sec, &vals[i].src_atime_nsec);
    split_ns(vals[i].src_mtime_ns, &vals[i].src_mtime_sec, &vals[i].src_mtime_nsec);
    split_ns(vals[i].src_ctime_ns, &vals[i].src_ctime_sec, &vals[i].src_ctime_nsec);
  }
  if (count && stat_projection_map >= 0) {
    if (group->stat_proj_count + count > group->stat_proj_cap) {
      size_t next = group->stat_proj_count + count;
      struct pi_stat_proj_key *grown = realloc(group->stat_proj_keys, next * sizeof(*grown));
      if (!grown) {
        err = ENOMEM;
      } else {
        group->stat_proj_keys = grown;
        group->stat_proj_cap = next;
      }
    }
    size_t i = 0;
    while (!err && i < count) {
      __u32 batch = count - i > 65536 ? 65536 : (__u32)(count - i);
      if (bpf_map_update_batch(stat_projection_map, keys + i, vals + i, &batch, NULL) == 0 && batch > 0) {
        memcpy(group->stat_proj_keys + group->stat_proj_count, keys + i, batch * sizeof(*keys));
        group->stat_proj_count += batch;
        i += batch;
        continue;
      }
      break;
    }
    for (; !err && i < count; i++) {
      err = domain_add_stat_proj(group, &keys[i], &vals[i]);
    }
  }
  free(keys);
  free(vals);
  if (!err && default_dev && first_src_dev && default_dev != first_src_dev)
    err = domain_add_dev_proj(group, default_dev, first_src_dev);
  free(buf);
  return err;
}

static void fill_stat_proj_from_host(struct pi_stat_proj_val *val, const struct stat *phys,
                                     const struct stat *src) {
  memset(val, 0, sizeof(*val));
  val->src_dev = (unsigned long long)src->st_dev;
  val->src_ino = (unsigned long long)src->st_ino;
  val->src_nlink = (unsigned long long)src->st_nlink;
  val->phys_nlink = (unsigned long long)phys->st_nlink;
  val->src_mode = (unsigned int)src->st_mode;
  val->phys_mode = (unsigned int)phys->st_mode;
  val->src_uid = (unsigned int)src->st_uid;
  val->phys_uid = (unsigned int)phys->st_uid;
  val->src_gid = (unsigned int)src->st_gid;
  val->phys_gid = (unsigned int)phys->st_gid;
  val->src_rdev = (unsigned long long)src->st_rdev;
  val->phys_rdev = (unsigned long long)phys->st_rdev;
  val->src_size = (unsigned long long)src->st_size;
  val->phys_size = (unsigned long long)phys->st_size;
  val->src_blksize = (unsigned long long)src->st_blksize;
  val->phys_blksize = (unsigned long long)phys->st_blksize;
  val->src_blocks = (unsigned long long)src->st_blocks;
  val->phys_blocks = (unsigned long long)phys->st_blocks;
  val->src_atime_ns = (long long)src->st_atim.tv_sec * 1000000000LL + src->st_atim.tv_nsec;
  val->phys_atime_ns = (long long)phys->st_atim.tv_sec * 1000000000LL + phys->st_atim.tv_nsec;
  val->src_mtime_ns = (long long)src->st_mtim.tv_sec * 1000000000LL + src->st_mtim.tv_nsec;
  val->phys_mtime_ns = (long long)phys->st_mtim.tv_sec * 1000000000LL + phys->st_mtim.tv_nsec;
  val->src_ctime_ns = (long long)src->st_ctim.tv_sec * 1000000000LL + src->st_ctim.tv_nsec;
  val->phys_ctime_ns = (long long)phys->st_ctim.tv_sec * 1000000000LL + phys->st_ctim.tv_nsec;
  val->src_atime_sec = src->st_atim.tv_sec;
  val->src_atime_nsec = (unsigned int)src->st_atim.tv_nsec;
  val->src_mtime_sec = src->st_mtim.tv_sec;
  val->src_mtime_nsec = (unsigned int)src->st_mtim.tv_nsec;
  val->src_ctime_sec = src->st_ctim.tv_sec;
  val->src_ctime_nsec = (unsigned int)src->st_ctim.tv_nsec;
  val->atime_policy = 3;
}

static int make_overlay_fd(const char *lower, const char *upper, const char *work) {
  int sfd = (int)syscall(SYS_fsopen, "overlay", FSOPEN_CLOEXEC);
  if (sfd < 0)
    return -errno;
  int err = 0;
  if (syscall(SYS_fsconfig, sfd, FSCONFIG_SET_STRING, "lowerdir", lower, 0) < 0 ||
      syscall(SYS_fsconfig, sfd, FSCONFIG_SET_STRING, "upperdir", upper, 0) < 0 ||
      syscall(SYS_fsconfig, sfd, FSCONFIG_SET_STRING, "workdir", work, 0) < 0 ||
      syscall(SYS_fsconfig, sfd, FSCONFIG_SET_FLAG, "userxattr", NULL, 0) < 0 ||
      syscall(SYS_fsconfig, sfd, FSCONFIG_CMD_CREATE, NULL, NULL, 0) < 0) {
    err = errno ? errno : EINVAL;
    close(sfd);
    return -err;
  }
  int mfd = (int)syscall(SYS_fsmount, sfd, FSMOUNT_CLOEXEC, MOUNT_ATTR_NOATIME);
  err = mfd < 0 ? (errno ? errno : EINVAL) : 0;
  close(sfd);
  return mfd < 0 ? -err : mfd;
}

static uint64_t probe_overlay_lower_dev(int ovl_fd, const char *lower, dev_t lower_dev,
                                        dev_t root_dev) {
  int lfd = open(lower, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOATIME);
  if (lfd < 0 && errno == EPERM)
    lfd = open(lower, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (lfd < 0)
    return 0;
  DIR *dir = fdopendir(lfd);
  if (!dir) {
    close(lfd);
    return 0;
  }
  uint64_t found = 0;
  struct dirent *ent;
  while ((ent = readdir(dir)) != NULL) {
    if (ent->d_name[0] == '.' &&
        (ent->d_name[1] == '\0' || (ent->d_name[1] == '.' && ent->d_name[2] == '\0')))
      continue;
    struct stat lst;
    if (fstatat(lfd, ent->d_name, &lst, AT_SYMLINK_NOFOLLOW) != 0)
      continue;
    if (lst.st_dev != lower_dev || S_ISDIR(lst.st_mode))
      continue;
    struct stat ost;
    if (fstatat(ovl_fd, ent->d_name, &ost, AT_SYMLINK_NOFOLLOW) == 0) {
      if (ost.st_dev != root_dev)
        found = (uint64_t)ost.st_dev;
      break;
    }
  }
  closedir(dir);
  return found;
}

static int open_tree_ro(const char *path) {
  int fd = (int)syscall(SYS_open_tree, AT_FDCWD, path, OPEN_TREE_CLONE | OPEN_TREE_CLOEXEC);
  if (fd < 0)
    return -errno;
  struct pi_mount_attr attr = {
      .attr_set = MOUNT_ATTR_RDONLY | MOUNT_ATTR_NOATIME,
      .attr_clr = MOUNT_ATTR__ATIME,
  };
  if (syscall(SYS_mount_setattr, fd, "", AT_EMPTY_PATH, &attr, sizeof(attr)) < 0) {
    int err = errno ? errno : EINVAL;
    close(fd);
    return -err;
  }
  return fd;
}

static int parse_nul_string(const char *buf, size_t max_bytes, size_t *pos, const char **out) {
  if (*pos >= max_bytes)
    return EINVAL;
  size_t len = strnlen(buf + *pos, max_bytes - *pos);
  if (*pos + len >= max_bytes)
    return EINVAL;
  *out = buf + *pos;
  *pos += len + 1;
  return 0;
}

struct ns_overlay_spec {
  char lower[PATH_MAX];
  char upper[PATH_MAX];
  char work[PATH_MAX];
  struct stat lower_stat;
};

struct ns_helper_report {
  int err;
  unsigned ovl_count;
  struct stat ovl_root[PI_NS_MAX_OVERLAYS];
  uint64_t ovl_lower_dev[PI_NS_MAX_OVERLAYS];
};

static int prepare_ns_overlay(struct domain *group, struct ns_overlay_spec *s,
                              const char *lower, const struct stat *lower_stat,
                              const char *upper_base, const char *upper,
                              const char *work_base, const char *work,
                              uid_t uid, gid_t gid) {
  snprintf(s->lower, sizeof(s->lower), "%s", lower);
  snprintf(s->upper, sizeof(s->upper), "%s", upper);
  snprintf(s->work, sizeof(s->work), "%s", work);
  s->lower_stat = *lower_stat;
  int err = mkdir_p_under(upper_base, s->upper, uid, gid);
  if (!err)
    err = mkdir_p_under(work_base, s->work, uid, gid);
  if (err)
    return err;
  int wfd = open(s->work, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (wfd >= 0) {
    clear_dir_tree(wfd, 0);
    close(wfd);
  }
  record_ns_work_root(group, s->work);
  return 0;
}

static int add_ns_overlay(struct domain *group, struct ns_overlay_spec *ovls, unsigned *ovl_count,
                          const char *lower, const struct stat *lower_stat,
                          const char *upper_base, const char *upper,
                          const char *work_base, const char *work,
                          uid_t uid, gid_t gid) {
  if (*ovl_count >= PI_NS_MAX_OVERLAYS)
    return ENOSPC;
  int err = prepare_ns_overlay(group, &ovls[*ovl_count], lower, lower_stat,
                               upper_base, upper, work_base, work, uid, gid);
  if (err)
    return err;
  struct stat st_up;
  if (!lstat(upper, &st_up) && (st_up.st_mode & 07777) != (lower_stat->st_mode & 07777))
    (void)chmod(upper, lower_stat->st_mode & 07777);
  (*ovl_count)++;
  return 0;
}

static void decode_mountinfo_path(const char *src, size_t len, char *dst, size_t dst_size) {
  size_t out = 0;
  for (size_t i = 0; i < len && out + 1 < dst_size; i++) {
    if (src[i] == '\\' && i + 3 < len &&
        src[i + 1] >= '0' && src[i + 1] <= '7' &&
        src[i + 2] >= '0' && src[i + 2] <= '7' &&
        src[i + 3] >= '0' && src[i + 3] <= '7') {
      dst[out++] = (char)(((src[i + 1] - '0') << 6) | ((src[i + 2] - '0') << 3) | (src[i + 3] - '0'));
      i += 3;
    } else {
      dst[out++] = src[i];
    }
  }
  dst[out] = '\0';
}

#define PI_NS_MAX_SUBMOUNTS 32

static unsigned collect_overlaid_submounts(const struct ns_overlay_spec *ovls, unsigned ovl_count,
                                           int git_ovl_idx, const char *shm_alias,
                                           const char *source_root, const char *sandbox_root,
                                           const char *private_upper, const char *private_work,
                                           const char *tmp_stage,
                                           char out_paths[PI_NS_MAX_SUBMOUNTS][PATH_MAX]) {
  FILE *fp = fopen("/proc/self/mountinfo", "re");
  if (!fp)
    return 0;
  unsigned count = 0;
  char line[PATH_MAX * 2];
  while (fgets(line, sizeof(line), fp) && count < PI_NS_MAX_SUBMOUNTS) {
    const char *p = line;
    int field = 0;
    const char *mp_start = NULL;
    size_t mp_len = 0;
    while (*p && *p != '\n') {
      const char *start = p;
      while (*p && *p != ' ' && *p != '\n') p++;
      if (field == 4) {
        mp_start = start;
        mp_len = (size_t)(p - start);
        break;
      }
      field++;
      if (*p == ' ') p++;
    }
    if (!mp_start || mp_len == 0)
      continue;
    char mp[PATH_MAX];
    decode_mountinfo_path(mp_start, mp_len, mp, sizeof(mp));
    if (mp[0] != '/' || strcmp(mp, "/") == 0)
      continue;
    int under_ovl = 0;
    int equals_ovl = (shm_alias[0] && strcmp(mp, shm_alias) == 0);
    for (unsigned i = 0; i < ovl_count; i++) {
      if (strcmp(mp, ovls[i].lower) == 0)
        equals_ovl = 1;
      if ((int)i != git_ovl_idx && path_is_under(ovls[i].lower, mp) && strcmp(ovls[i].lower, mp) != 0)
        under_ovl = 1;
    }
    if (!under_ovl || equals_ovl)
      continue;
    if (path_is_under(source_root, mp) || path_is_under(sandbox_root, mp) ||
        path_is_under(mp, private_upper) || path_is_under(private_upper, mp) ||
        path_is_under(mp, private_work) || path_is_under(private_work, mp) ||
        path_is_under(mp, tmp_stage) || path_is_under(tmp_stage, mp))
      continue;
    int dup = 0;
    for (unsigned i = 0; i < count; i++) {
      if (strcmp(out_paths[i], mp) == 0) {
        dup = 1;
        break;
      }
    }
    if (dup)
      continue;
    struct stat st_mp;
    if (lstat(mp, &st_mp) != 0 || !S_ISDIR(st_mp.st_mode))
      continue;
    snprintf(out_paths[count++], PATH_MAX, "%s", mp);
  }
  fclose(fp);
  /* Mount shallower submounts before nested ones. */
  for (unsigned i = 0; i < count; i++) {
    for (unsigned j = i + 1; j < count; j++) {
      if (strlen(out_paths[j]) < strlen(out_paths[i])) {
        char tmp[PATH_MAX];
        memcpy(tmp, out_paths[i], PATH_MAX);
        memcpy(out_paths[i], out_paths[j], PATH_MAX);
        memcpy(out_paths[j], tmp, PATH_MAX);
      }
    }
  }
  return count;
}

static int handle_ns_setup(struct domain *group, struct pi_domain_packet *message,
                           const struct ucred *peer, struct ring_buffer *events) {
  size_t max_bytes = (size_t)message->count * 8;
  const char *buf = (const char *)message->values;
  size_t pos = 0;
  const char *source_root, *sandbox_root, *git_dir, *metadata_image;
  const char *private_upper, *private_work, *tmp_stage, *home_dir;
  const char *max_procs_str, *sock_count_str, *denied_count_str;
  if (parse_nul_string(buf, max_bytes, &pos, &source_root) ||
      parse_nul_string(buf, max_bytes, &pos, &sandbox_root) ||
      parse_nul_string(buf, max_bytes, &pos, &git_dir) ||
      parse_nul_string(buf, max_bytes, &pos, &metadata_image) ||
      parse_nul_string(buf, max_bytes, &pos, &private_upper) ||
      parse_nul_string(buf, max_bytes, &pos, &private_work) ||
      parse_nul_string(buf, max_bytes, &pos, &tmp_stage) ||
      parse_nul_string(buf, max_bytes, &pos, &home_dir) ||
      parse_nul_string(buf, max_bytes, &pos, &max_procs_str) ||
      parse_nul_string(buf, max_bytes, &pos, &sock_count_str))
    return EINVAL;
  unsigned long sock_count = strtoul(sock_count_str, NULL, 10);
  if (sock_count > 8)
    return EINVAL;
  const char *sockets[8];
  for (unsigned long i = 0; i < sock_count; i++)
    if (parse_nul_string(buf, max_bytes, &pos, &sockets[i]))
      return EINVAL;
  if (parse_nul_string(buf, max_bytes, &pos, &denied_count_str))
    return EINVAL;
  unsigned long denied_count = strtoul(denied_count_str, NULL, 10);
  if (denied_count > 64)
    return EINVAL;
  const char *denied_raw[64];
  for (unsigned long i = 0; i < denied_count; i++)
    if (parse_nul_string(buf, max_bytes, &pos, &denied_raw[i]))
      return EINVAL;

  int sandbox_private_fuse = 0;
  struct stat st_source, st_sandbox, st_upper, st_work, st_tmp_stage, st_git;
  memset(&st_sandbox, 0, sizeof(st_sandbox));
  int err = validate_overlay_dir(source_root, peer->uid, 1, &st_source);
  if (!err) {
    int sb_err = validate_overlay_dir(sandbox_root, peer->uid, 1, &st_sandbox);
    if (sb_err == EACCES && sandbox_root[0] == '/' && !strstr(sandbox_root, "/..")) {
      char parent_buf[PATH_MAX];
      snprintf(parent_buf, sizeof(parent_buf), "%s", sandbox_root);
      char *slash = strrchr(parent_buf, '/');
      struct stat st_parent;
      if (slash && slash != parent_buf) {
        *slash = '\0';
        if (!validate_overlay_dir(parent_buf, peer->uid, 1, &st_parent)) {
          sandbox_private_fuse = 1;
          sb_err = 0;
        }
      }
    }
    err = sb_err;
  }
  if (!err) err = validate_overlay_dir(private_upper, peer->uid, 1, &st_upper);
  if (!err) err = validate_overlay_dir(private_work, peer->uid, 1, &st_work);
  if (!err) err = validate_overlay_dir(tmp_stage, peer->uid, 1, &st_tmp_stage);
  if (!err && git_dir[0]) err = validate_overlay_dir(git_dir, peer->uid, 0, &st_git);
  if (err)
    return err;

  for (unsigned long i = 0; i < sock_count; i++) {
    char canon[PATH_MAX];
    struct stat st_sock;
    if (!sockets[i][0] || !realpath(sockets[i], canon) || strcmp(canon, sockets[i]) != 0 ||
        lstat(sockets[i], &st_sock) || !S_ISSOCK(st_sock.st_mode) || st_sock.st_uid != peer->uid)
      return EINVAL;
  }

  const char *denied_paths[64];
  int denied_is_dir[64];
  unsigned active_denied = 0;
  for (unsigned long i = 0; i < denied_count; i++) {
    if (!denied_raw[i] || denied_raw[i][0] != '/')
      continue;
    struct stat st_d;
    if (lstat(denied_raw[i], &st_d) != 0)
      continue;
    if (S_ISLNK(st_d.st_mode))
      continue;
    denied_paths[active_denied] = denied_raw[i];
    denied_is_dir[active_denied] = S_ISDIR(st_d.st_mode) ? 1 : 0;
    active_denied++;
  }

  /* Map full host UID/GID identity into the child's user namespace. */
  char map_path[64];
  snprintf(map_path, sizeof(map_path), "/proc/%d/uid_map", peer->pid);
  if ((err = write_exact_file(map_path, "0 0 4294967295\n")))
    return err;
  snprintf(map_path, sizeof(map_path), "/proc/%d/gid_map", peer->pid);
  if ((err = write_exact_file(map_path, "0 0 4294967295\n")))
    return err;

  group->ns_owner_uid = peer->uid;
  if (!group->ns_metadata_loaded) {
    if (!sandbox_private_fuse &&
        (err = domain_add_dev_proj(group, (uint64_t)st_sandbox.st_dev, (uint64_t)st_source.st_dev)))
      return err;
    if (metadata_image[0]) {
      if ((err = load_pimd_metadata(group, metadata_image, peer->uid)))
        return err;
    }
    group->ns_metadata_loaded = 1;
  }

  struct ns_overlay_spec ovls[PI_NS_MAX_OVERLAYS];
  unsigned ovl_count = 0;
  int git_ovl_idx = -1;
  char shm_canon[PATH_MAX];
  char shm_alias[PATH_MAX];
  shm_canon[0] = '\0';
  shm_alias[0] = '\0';
  char up_buf[PATH_MAX], wk_buf[PATH_MAX];
  struct stat st_ovl;
  if (!path_is_under("/tmp", tmp_stage) && !lstat("/tmp", &st_ovl) && S_ISDIR(st_ovl.st_mode)) {
    snprintf(up_buf, sizeof(up_buf), "%s/upper", tmp_stage);
    snprintf(wk_buf, sizeof(wk_buf), "%s/work", tmp_stage);
    if ((err = add_ns_overlay(group, ovls, &ovl_count, "/tmp", &st_ovl, tmp_stage, up_buf,
                              tmp_stage, wk_buf, peer->uid, peer->gid)))
      return err;
  }
  if (!path_is_under("/var/tmp", private_upper) && !path_is_under("/var/tmp", private_work) &&
      !lstat("/var/tmp", &st_ovl) && S_ISDIR(st_ovl.st_mode)) {
    snprintf(up_buf, sizeof(up_buf), "%s/var/tmp", private_upper);
    snprintf(wk_buf, sizeof(wk_buf), "%s/var_tmp", private_work);
    if ((err = add_ns_overlay(group, ovls, &ovl_count, "/var/tmp", &st_ovl, private_upper,
                              up_buf, private_work, wk_buf, peer->uid, peer->gid)))
      return err;
  }
  if (realpath("/dev/shm", shm_canon) && !lstat(shm_canon, &st_ovl) && S_ISDIR(st_ovl.st_mode) &&
      !path_is_under("/tmp", shm_canon) && !path_is_under("/var/tmp", shm_canon) &&
      !path_is_under(shm_canon, private_work) && !path_is_under(private_work, shm_canon)) {
    snprintf(up_buf, sizeof(up_buf), "%s/shm-upper", private_work);
    snprintf(wk_buf, sizeof(wk_buf), "%s/shm-work", private_work);
    if ((err = add_ns_overlay(group, ovls, &ovl_count, shm_canon, &st_ovl, private_work,
                              up_buf, private_work, wk_buf, peer->uid, peer->gid)))
      return err;
    if (strcmp(shm_canon, "/run/shm") != 0) {
      struct stat st_alias;
      if (!lstat("/run/shm", &st_alias) && S_ISDIR(st_alias.st_mode) &&
          st_alias.st_dev == st_ovl.st_dev && st_alias.st_ino == st_ovl.st_ino)
        snprintf(shm_alias, sizeof(shm_alias), "%s", "/run/shm");
    }
  } else {
    shm_canon[0] = '\0';
  }
  if (home_dir[0] == '/' && strcmp(home_dir, "/") != 0 &&
      !path_is_under("/tmp", home_dir) && !path_is_under("/var/tmp", home_dir) &&
      !path_is_under(home_dir, private_upper) && !path_is_under(home_dir, private_work) &&
      !validate_overlay_dir(home_dir, peer->uid, 1, &st_ovl)) {
    snprintf(up_buf, sizeof(up_buf), "%s%s", private_upper, home_dir);
    snprintf(wk_buf, sizeof(wk_buf), "%s/home", private_work);
    if ((err = add_ns_overlay(group, ovls, &ovl_count, home_dir, &st_ovl, private_upper,
                              up_buf, private_work, wk_buf, peer->uid, peer->gid)))
      return err;
  }
  if (git_dir[0]) {
    if (path_is_under(git_dir, private_work) || path_is_under(private_work, git_dir))
      return EINVAL;
    snprintf(up_buf, sizeof(up_buf), "%s/git-upper", private_work);
    snprintf(wk_buf, sizeof(wk_buf), "%s/git-work", private_work);
    git_ovl_idx = (int)ovl_count;
    if ((err = add_ns_overlay(group, ovls, &ovl_count, git_dir, &st_git, private_work,
                              up_buf, private_work, wk_buf, peer->uid, peer->gid)))
      return err;
  }

  char submounts[PI_NS_MAX_SUBMOUNTS][PATH_MAX];
  unsigned sub_count = collect_overlaid_submounts(
      ovls, ovl_count, git_ovl_idx, shm_alias, source_root, sandbox_root,
      private_upper, private_work, tmp_stage, submounts);

  int rpipe[2];
  if (pipe2(rpipe, O_CLOEXEC))
    return errno;
  pid_t helper = fork();
  if (helper < 0) {
    int e = errno;
    close(rpipe[0]);
    close(rpipe[1]);
    return e;
  }
  if (helper == 0) {
    close(rpipe[0]);
    struct ns_helper_report rep = {.err = 0, .ovl_count = ovl_count};
    int ovl_fds[PI_NS_MAX_OVERLAYS];
    for (unsigned i = 0; i < PI_NS_MAX_OVERLAYS; i++) ovl_fds[i] = -1;
    int sub_fds[PI_NS_MAX_SUBMOUNTS];
    for (unsigned i = 0; i < PI_NS_MAX_SUBMOUNTS; i++) sub_fds[i] = -1;
    int ws_fd = -1;
    int sock_fds[8];
    for (int i = 0; i < 8; i++) sock_fds[i] = -1;
    int deny_fds[64];
    for (int i = 0; i < 64; i++) deny_fds[i] = -1;
    int ufd = -1, mfd = -1;

    /* Detach from the caller's mount namespace before mount_setattr on cloned trees
     * so namespace_change/mount_watch hooks never invalidate concurrent host proofs. */
    if (unshare(CLONE_NEWNS)) {
      rep.err = errno;
      goto child_out;
    }

    for (unsigned i = 0; i < ovl_count; i++) {
      ovl_fds[i] = make_overlay_fd(ovls[i].lower, ovls[i].upper, ovls[i].work);
      if (ovl_fds[i] < 0) {
        rep.err = -ovl_fds[i];
        goto child_out;
      }
      if (fstat(ovl_fds[i], &rep.ovl_root[i])) {
        rep.err = errno;
        goto child_out;
      }
      rep.ovl_lower_dev[i] = probe_overlay_lower_dev(
          ovl_fds[i], ovls[i].lower, ovls[i].lower_stat.st_dev, rep.ovl_root[i].st_dev);
    }
    for (unsigned i = 0; i < sub_count; i++) {
      sub_fds[i] = open_tree_ro(submounts[i]);
      if (sub_fds[i] < 0 && path_is_under(submounts[i], source_root)) {
        rep.err = -sub_fds[i];
        goto child_out;
      }
    }
    ws_fd = (int)syscall(SYS_open_tree, AT_FDCWD, sandbox_root,
                         OPEN_TREE_CLONE | OPEN_TREE_CLOEXEC | AT_RECURSIVE);
    if (ws_fd < 0) {
      rep.err = errno;
      goto child_out;
    }
    for (unsigned long i = 0; i < sock_count; i++) {
      sock_fds[i] = (int)syscall(SYS_open_tree, AT_FDCWD, sockets[i],
                                 OPEN_TREE_CLONE | OPEN_TREE_CLOEXEC);
      if (sock_fds[i] < 0) {
        rep.err = errno;
        goto child_out;
      }
    }
    for (unsigned i = 0; i < active_denied; i++) {
      deny_fds[i] = open_tree_ro(denied_is_dir[i] ? deny_dir_path : deny_file_path);
      if (deny_fds[i] < 0) {
        rep.err = -deny_fds[i];
        goto child_out;
      }
    }
    char ns_path[64];
    snprintf(ns_path, sizeof(ns_path), "/proc/%d/ns/user", peer->pid);
    ufd = open(ns_path, O_RDONLY | O_CLOEXEC);
    snprintf(ns_path, sizeof(ns_path), "/proc/%d/ns/mnt", peer->pid);
    mfd = open(ns_path, O_RDONLY | O_CLOEXEC);
    if (ufd < 0 || mfd < 0) {
      rep.err = errno ? errno : ESRCH;
      goto child_out;
    }
    if (setns(ufd, CLONE_NEWUSER) || setns(mfd, CLONE_NEWNS)) {
      rep.err = errno;
      goto child_out;
    }
    if (mount(NULL, "/", NULL, MS_REC | MS_SLAVE, NULL)) {
      rep.err = errno;
      goto child_out;
    }
    for (unsigned i = 0; i < ovl_count; i++) {
      if ((int)i == git_ovl_idx)
        continue;
      if (syscall(SYS_move_mount, ovl_fds[i], "", AT_FDCWD, ovls[i].lower,
                  MOVE_MOUNT_F_EMPTY_PATH) < 0) {
        rep.err = errno;
        goto child_out;
      }
    }
    if (shm_canon[0] && shm_alias[0] && mount(shm_canon, shm_alias, NULL, MS_BIND, NULL) < 0) {
      rep.err = errno;
      goto child_out;
    }
    for (unsigned i = 0; i < sub_count; i++) {
      if (sub_fds[i] < 0)
        continue;
      if (syscall(SYS_move_mount, sub_fds[i], "", AT_FDCWD, submounts[i],
                  MOVE_MOUNT_F_EMPTY_PATH) < 0) {
        if (path_is_under(submounts[i], source_root)) {
          rep.err = errno;
          goto child_out;
        }
      }
    }
    if (syscall(SYS_move_mount, ws_fd, "", AT_FDCWD, source_root,
                MOVE_MOUNT_F_EMPTY_PATH) < 0) {
      rep.err = errno;
      goto child_out;
    }
    for (unsigned long i = 0; i < sock_count; i++) {
      if (syscall(SYS_move_mount, sock_fds[i], "", AT_FDCWD, sockets[i],
                  MOVE_MOUNT_F_EMPTY_PATH) < 0) {
        rep.err = errno;
        goto child_out;
      }
    }
    for (unsigned i = 0; i < active_denied; i++) {
      struct stat st_chk;
      if (lstat(denied_paths[i], &st_chk) == 0) {
        (void)syscall(SYS_move_mount, deny_fds[i], "", AT_FDCWD, denied_paths[i],
                      MOVE_MOUNT_F_EMPTY_PATH);
      }
    }
    if (git_ovl_idx >= 0) {
      if (sandbox_private_fuse) {
        struct __user_cap_header_struct hdr = {.version = _LINUX_CAPABILITY_VERSION_3, .pid = 0};
        struct __user_cap_data_struct cap[2] = {};
        if (prctl(PR_SET_KEEPCAPS, 1, 0, 0, 0) < 0 ||
            syscall(SYS_capget, &hdr, cap) < 0 ||
            setresgid(peer->gid, peer->gid, peer->gid) < 0 ||
            setresuid(peer->uid, peer->uid, peer->uid) < 0) {
          rep.err = errno;
          goto child_out;
        }
        cap[0].effective = cap[0].permitted;
        cap[1].effective = cap[1].permitted;
        if (syscall(SYS_capset, &hdr, cap) < 0) {
          rep.err = errno;
          goto child_out;
        }
      }
      char target_git[PATH_MAX];
      struct stat st_tg;
      int git_len = snprintf(target_git, sizeof(target_git), "%s/.git", source_root);
      if (git_len < 0 || (size_t)git_len >= sizeof(target_git)) {
        rep.err = ENAMETOOLONG;
        goto child_out;
      }
      if (lstat(target_git, &st_tg) != 0) {
        rep.err = errno ? errno : EIO;
        goto child_out;
      }
      if (!S_ISDIR(st_tg.st_mode)) {
        rep.err = ENOTDIR;
        goto child_out;
      }
      if (syscall(SYS_move_mount, ovl_fds[git_ovl_idx], "", AT_FDCWD, target_git,
                  MOVE_MOUNT_F_EMPTY_PATH) < 0) {
        rep.err = errno ? errno : EIO;
        goto child_out;
      }
    }
  child_out:
    if (write(rpipe[1], &rep, sizeof(rep)) != (ssize_t)sizeof(rep))
      _exit(2);
    _exit(rep.err ? 1 : 0);
  }
  close(rpipe[1]);
  struct ns_helper_report rep = {.err = EIO};
  ssize_t rgot = 0;
  int rb_fd = events ? ring_buffer__epoll_fd(events) : -1;
  while (rgot < (ssize_t)sizeof(rep)) {
    if (rb_fd >= 0) {
      struct pollfd wait_fds[2] = {{.fd = rpipe[0], .events = POLLIN},
                                   {.fd = rb_fd, .events = POLLIN}};
      int pr = poll(wait_fds, 2, PI_DOMAIN_POLL_MS);
      if (pr < 0 && errno == EINTR)
        continue;
      (void)ring_buffer__consume(events);
      if (pr <= 0 || !(wait_fds[0].revents & (POLLIN | POLLHUP | POLLERR)))
        continue;
    }
    ssize_t n = read(rpipe[0], ((char *)&rep) + rgot, sizeof(rep) - (size_t)rgot);
    if (n <= 0) {
      if (n < 0 && errno == EINTR)
        continue;
      break;
    }
    rgot += n;
  }
  close(rpipe[0]);
  int hst = 0;
  while (waitpid(helper, &hst, 0) < 0 && errno == EINTR) {
  }
  if (events)
    (void)ring_buffer__consume(events);
  if (rgot != (ssize_t)sizeof(rep))
    return EIO;
  if (rep.err)
    return rep.err;

  for (unsigned i = 0; i < rep.ovl_count && i < ovl_count; i++) {
    if ((err = domain_add_dev_proj(group, (uint64_t)rep.ovl_root[i].st_dev,
                                   (uint64_t)ovls[i].lower_stat.st_dev)))
      return err;
    if (rep.ovl_lower_dev[i] && rep.ovl_lower_dev[i] != (uint64_t)rep.ovl_root[i].st_dev &&
        (err = domain_add_dev_proj(group, rep.ovl_lower_dev[i],
                                   (uint64_t)ovls[i].lower_stat.st_dev)))
      return err;
    struct pi_stat_proj_key okey = {
        .owner = group->id,
        .dev = (uint64_t)rep.ovl_root[i].st_dev,
        .ino = (uint64_t)rep.ovl_root[i].st_ino,
    };
    struct pi_stat_proj_val oval;
    fill_stat_proj_from_host(&oval, &rep.ovl_root[i], &ovls[i].lower_stat);
    if ((err = domain_add_stat_proj(group, &okey, &oval)))
      return err;
  }

  group->observing = 0;
  if (pids_control_enabled && max_procs_str[0] &&
      strspn(max_procs_str, "0123456789") == strlen(max_procs_str))
    (void)write_value(group->path, "pids.max", max_procs_str);

  message->count = 0;
  return 0;
}

static int respond(struct pi_domain_packet *message, const struct ucred *peer, pid_t application,
                   int *descriptor, struct ring_buffer *events) {
  if (message->count > PI_DOMAIN_VALUES || !descendant(peer->pid, application))
    return EACCES;
  int active = producing(peer->pid);
  if (active < 0 ||
      (active && message->operation != PI_DOMAIN_JOIN && message->operation != PI_DOMAIN_NS_SETUP))
    return EACCES;
  struct domain *group = NULL;
  for (unsigned index = 0; index < PI_DOMAIN_LIMIT; index++)
    if (groups[index].id == message->domain && message->domain)
      group = &groups[index];
  if (message->operation == PI_DOMAIN_HELLO) {
    if (message->count || message->domain)
      return EINVAL;
    message->count = 8;
    memcpy(message->values, PI_DOMAIN_BUILD, 64);
    return 0;
  }
  if (message->operation == PI_DOMAIN_OVERLAY_MOUNT) {
    if (!message->count || message->domain)
      return EINVAL;
    size_t max_bytes = (size_t)message->count * 8;
    const char *buf = (const char *)message->values;
    const char *parts[4];
    size_t pos = 0;
    for (int i = 0; i < 4; i++) {
      if (pos >= max_bytes)
        return EINVAL;
      size_t len = strnlen(buf + pos, max_bytes - pos);
      if (pos + len >= max_bytes || len == 0)
        return EINVAL;
      parts[i] = buf + pos;
      pos += len + 1;
    }
    struct stat st_lower, st_upper, st_work, st_merged;
    int err = validate_overlay_dir(parts[0], peer->uid, 0, &st_lower);
    if (!err) err = validate_overlay_dir(parts[1], peer->uid, 1, &st_upper);
    if (!err) err = validate_overlay_dir(parts[2], peer->uid, 1, &st_work);
    if (!err) err = validate_overlay_dir(parts[3], peer->uid, 1, &st_merged);
    if (err)
      return err;
    if (st_upper.st_dev != st_work.st_dev)
      return EXDEV;
    if (overlay_sequence == UINT64_MAX)
      return EOVERFLOW;
    struct overlay_mount *slot = NULL;
    for (unsigned index = 0; index < PI_DOMAIN_LIMIT; index++)
      if (!overlays[index].id) {
        slot = &overlays[index];
        break;
      }
    if (!slot)
      return ENOSPC;
    char opts[PATH_MAX * 3 + 96];
    int n = snprintf(opts, sizeof(opts),
                     "lowerdir=%s,upperdir=%s,workdir=%s,xino=on,index=on,userxattr",
                     parts[0], parts[1], parts[2]);
    if (n < 0 || (size_t)n >= sizeof(opts))
      return ENAMETOOLONG;
    if (mount("overlay", parts[3], "overlay", MS_NOATIME | MS_NODEV | MS_NOSUID, opts))
      return errno;
    slot->id = ++overlay_sequence;
    snprintf(slot->merged, sizeof(slot->merged), "%s", parts[3]);
    snprintf(slot->work, sizeof(slot->work), "%s", parts[2]);
    message->domain = slot->id;
    message->count = 0;
    return 0;
  }
  if (message->operation == PI_DOMAIN_OVERLAY_UMOUNT) {
    if (message->count || !message->domain)
      return EINVAL;
    message->count = 0;
    for (unsigned index = 0; index < PI_DOMAIN_LIMIT; index++) {
      if (overlays[index].id == message->domain)
        return retire_overlay(&overlays[index], peer->uid);
    }
    return 0;
  }
  if (message->operation == PI_DOMAIN_OPEN) {
    if (message->count || message->domain)
      return EINVAL;
    if (domain_sequence == UINT64_MAX)
      return EOVERFLOW;
    for (unsigned index = 0; index < PI_DOMAIN_LIMIT; index++)
      if (!groups[index].id) {
        group = &groups[index];
        break;
      }
    if (!group)
      return ENOSPC;
    group->trace = -1;
    group->killed = 0;
    snprintf(group->path, sizeof(group->path), "%s/domain-%u", group_root,
             (unsigned)(group - groups));
    struct stat info;
    if (mkdir(group->path, 0755))
      return errno;
    (void)apply_domain_weight(group->path, 1);
    if (stat(group->path, &info)) {
      int error = errno;
      rmdir(group->path);
      return error;
    }
    /* Kernel object numbers can be recycled. Retained descriptions and tasks
     * name this non-repeating owner, including after its cgroup has gone. */
    group->id = ++domain_sequence;
    group->cgroup = info.st_ino;
    group->owner = peer->pid;
    struct stat namespace;
    if (stat("/proc/self/ns/pid", &namespace)) {
      int error = errno;
      retire(group, events);
      return error;
    }
    struct pi_domain_state state = {.namespace_device = namespace.st_dev,
                                    .namespace_inode = namespace.st_ino};
    char mount_namespace[64];
    snprintf(mount_namespace, sizeof(mount_namespace), "/proc/%d/ns/mnt", peer->pid);
    if (stat(mount_namespace, &namespace)) {
      int error = errno;
      retire(group, events);
      return error;
    }
    state.mount_namespace = namespace.st_ino;
    if (bpf_map_update_elem(domain_map, &group->id, &state, BPF_NOEXIST)) {
      int error = errno;
      retire(group, events);
      return error;
    }
    if (bpf_map_update_elem(membership_map, &group->cgroup, &group->id, BPF_NOEXIST)) {
      int error = errno;
      retire(group, events);
      return error;
    }
    message->domain = group->id;
    return 0;
  }
  if (!group || (message->operation != PI_DOMAIN_JOIN &&
                 message->operation != PI_DOMAIN_NS_SETUP && group->owner != peer->pid))
    return EACCES;
  if (message->operation == PI_DOMAIN_NS_SETUP) {
    if (group->killed)
      return ECANCELED;
    if (active || !message->count || !descendant(peer->pid, group->owner) ||
        peer->pid == group->owner)
      return EACCES;
    return handle_ns_setup(group, message, peer, events);
  }
  if (message->operation == PI_DOMAIN_JOIN) {
    /* A producing task cannot migrate itself out of an already observed domain.
     */
    if (group->killed)
      return ECANCELED;
    if (active || message->count || !descendant(peer->pid, group->owner) ||
        peer->pid == group->owner)
      return EACCES;
    char pid[32];
    snprintf(pid, sizeof(pid), "%d", peer->pid);
    return write_value(group->path, "cgroup.procs", pid);
  }
  if (message->operation == PI_DOMAIN_CLOSE)
    return message->count ? EINVAL : retire(group, events);
  if (message->operation == PI_DOMAIN_KILL) {
    if (message->count)
      return EINVAL;
    message->count = 0;
    if (group->observing)
      return EPERM;
    if (!group->killed) {
      group->killed = 1;
      int error = write_value(group->path, "cgroup.kill", "1");
      if (error && error != ENOENT)
        return error;
    }
    unsigned long long populated = 1;
    if (!read_cgroup_populated(group->path, &populated)) {
      if (populated != 0 && !group->kill_events_fd) {
        char events_path[PATH_MAX];
        if (snprintf(events_path, sizeof(events_path), "%s/cgroup.events", group->path) <
            (int)sizeof(events_path)) {
          int efd = open(events_path, O_RDONLY | O_CLOEXEC);
          if (efd >= 0) {
            char scratch[128];
            ssize_t ignored = read(efd, scratch, sizeof(scratch));
            (void)ignored;
            if (!read_cgroup_populated(group->path, &populated) && populated == 0)
              close(efd);
            else
              group->kill_events_fd = efd + 1;
          }
        }
      }
      message->values[0] = populated;
      message->count = 1;
    }
    return 0;
  }
  if (message->operation == PI_DOMAIN_NOTIFY) {
    if (message->count)
      return EINVAL;
    if (group->notify_tx) {
      close(group->notify_tx - 1);
      group->notify_tx = 0;
      group->notify_armed = 0;
    }
    int pair[2];
    if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair))
      return errno;
    group->notify_tx = pair[0] + 1;
    group->notify_armed = 0;
    *descriptor = pair[1];
    message->count = 1;
    message->values[0] = 0;
    return 0;
  }
  if (message->operation == PI_DOMAIN_PRIORITY) {
    if (message->count != 1)
      return EINVAL;
    unsigned long long boost = message->values[0];
    if (!group->observing) {
      int error = apply_domain_weight(group->path, boost == 0);
      if (error && error != ENOENT)
        return error;
    }
    unsigned long long usage_usec = 0;
    unsigned long long pids_current = 0;
    if (!read_cgroup_stats(group->path, &usage_usec, &pids_current)) {
      message->values[0] = usage_usec;
      message->values[1] = pids_current;
      message->count = 2;
    } else {
      message->count = 0;
    }
    return 0;
  }
  struct pi_domain_state state;
  if (bpf_map_lookup_elem(domain_map, &group->id, &state))
    return errno;
  if (message->operation == PI_DOMAIN_TRACE) {
    if (message->count > 1)
      return EINVAL;
    int speculative = message->count == 1 && message->values[0] != 0;
    int error = metadata_open(group, speculative, &state);
    if (error)
      return error;
    *descriptor = group->trace;
    message->count = 1;
    message->values[0] = 0;
    return 0;
  }
  if (message->operation == PI_DOMAIN_EVENTS) {
    if (message->count > 1 || !group->events)
      return EINVAL;
    if (message->count == 1) {
      uint64_t consumed_offset = message->values[0];
      if (consumed_offset < group->event_read || consumed_offset > group->event_bytes)
        return EINVAL;
      group->event_read = consumed_offset;
    }
    /* The sampled production count precedes this drain. Concurrent children may
     * append more, but cannot make the sampled prefix incomplete. */
    for (unsigned idle = 0; group->event_count < state.metadata_records && idle < PI_DOMAIN_DRAIN_ATTEMPTS;) {
      int consumed = ring_buffer__consume(events);
      if (consumed < 0)
        return EIO;
      if (consumed > 0) {
        idle = 0;
        continue;
      }
      if (group->event_count >= state.metadata_records)
        break;
      int polled = ring_buffer__poll(events, PI_DOMAIN_POLL_MS);
      if (polled < 0 && errno != EINTR)
        return EIO;
      if (polled > 0) {
        idle = 0;
        continue;
      }
      consumed = ring_buffer__consume(events);
      if (consumed < 0)
        return EIO;
      idle = consumed > 0 ? 0 : idle + 1;
    }
    if (group->event_count < state.metadata_records)
      return EAGAIN;
    group->notify_armed = 0;
    message->count = 4;
    message->values[0] = group->event_bytes;
    message->values[1] = state.metadata_records;
    message->values[2] = state.metadata_lost | group->event_lost;
    message->values[3] = group->event_count;
    return 0;
  }
  unsigned zero = 0;
  struct pi_version_clock clock;
  if (bpf_map_lookup_elem(clock_map, &zero, &clock))
    return errno;
  if (message->operation == PI_DOMAIN_WATCH) {
    if (state.root_count || !message->count)
      return EINVAL;
    const char *input = (const char *)message->values;
    size_t bytes = message->count * sizeof(*message->values);
    size_t offset = 0;
    while (offset < bytes && input[offset]) {
      size_t length = strnlen(input + offset, bytes - offset);
      char resolved[PATH_MAX];
      struct stat info;
      if (length == bytes - offset)
        return EINVAL;
      if (length >= PATH_MAX)
        return ENAMETOOLONG;
      if (state.root_count >= PI_DOMAIN_ROOTS)
        return ENOSPC;
      if (!realpath(input + offset, resolved) || stat(resolved, &info))
        return errno;
      if (strcmp(input + offset, resolved))
        return EINVAL;
      if (!S_ISDIR(info.st_mode))
        return ENOTDIR;
      if (info.st_uid != peer->uid || (info.st_mode & 0022))
        return EACCES;
      offset += length + 1;
      for (unsigned depth = 0;; depth++) {
        if (depth >= PI_DOMAIN_ANCESTORS)
          return E2BIG;
        if (stat(resolved, &info))
          return errno;
        struct pi_domain_inode node = {((uint64_t)major(info.st_dev) << 20) | minor(info.st_dev),
                                       info.st_ino};
        if (!depth)
          state.roots[state.root_count] = node;
        else {
          unsigned index = 0;
          while (index < state.ancestor_count && (state.ancestors[index].device != node.device ||
                                                  state.ancestors[index].inode != node.inode))
            index++;
          if (index == PI_DOMAIN_ANCESTORS)
            return E2BIG;
          if (index == state.ancestor_count)
            state.ancestors[state.ancestor_count++] = node;
        }
        if (!strcmp(resolved, "/"))
          break;
        char *slash = strrchr(resolved, '/');
        if (!slash)
          return EINVAL;
        if (slash == resolved)
          slash++;
        *slash = 0;
      }
      state.root_count++;
    }
    if (!state.root_count)
      return EINVAL;
    group->watched = clock.version;
    if (bpf_map_update_elem(domain_map, &group->id, &state, BPF_EXIST))
      return errno;
    message->count = 0;
    return 0;
  }
  if (message->operation == PI_DOMAIN_ADMIT) {
    if (!state.root_count || !message->count || message->count % 3)
      return EINVAL;
    if (clock.lost || state.uncertain)
      return EAGAIN;
    uint64_t observed[PI_DOMAIN_VALUES / 3];
    for (unsigned index = 0; index < message->count; index += 3) {
      dev_t device = message->values[index + 1];
      struct pi_domain_record key = {1, ((uint64_t)major(device) << 20) | minor(device),
                                     message->values[index + 2]};
      struct pi_object_version object = {0};
      if (read_version(key, &object))
        return errno;
      observed[index / 3] = object.version;
    }
    struct pi_domain_admission current;
    struct input_inspection inspection = {message, 0};
    int error = iterate_files(peer->pid, input_query, &current, sizeof(current), inspected_input,
                              &inspection);
    if (error || inspection.found != message->count / 3)
      return error ? error : EAGAIN;
    for (unsigned index = 0; index < message->count; index += 3) {
      dev_t device = message->values[index + 1];
      struct pi_domain_record key = {1, ((uint64_t)major(device) << 20) | minor(device),
                                     message->values[index + 2]};
      struct pi_object_version object = {0};
      if (read_version(key, &object))
        return errno;
      if (object.version != observed[index / 3] || object.active ||
          (object.uncertain & ~(4U | 16U | 32U)))
        return EAGAIN;
    }
    struct pi_version_clock checked;
    if (bpf_map_lookup_elem(clock_map, &zero, &checked))
      return errno;
    if (checked.lost)
      return EAGAIN;
    message->count = 0;
    return 0;
  }
  if (message->operation == PI_DOMAIN_VERSION || message->operation == PI_DOMAIN_CHANGES) {
    for (unsigned index = 0; index < state.ancestor_count; index++) {
      struct pi_domain_inode ancestor = state.ancestors[index];
      struct pi_object_version observed;
      struct pi_domain_record key = {1, ancestor.device, ancestor.inode};
      if (read_version(key, &observed)) return errno;
      if (observed.binding > group->watched || observed.binding_active ||
          (observed.uncertain & ~(4U | 16U | 32U)))
        state.uncertain |= 8;
    }
  }
  if (message->operation == PI_DOMAIN_VERSION) {
    if (message->count || !state.root_count)
      return EINVAL;
    message->count = 3;
    message->values[0] = clock.version;
    message->values[1] = clock.lost;
    message->values[2] = state.uncertain;
    return 0;
  }
  if (message->operation == PI_DOMAIN_CHANGES) {
    if (!state.root_count || !message->count || (message->count - 1) % 3)
      return EINVAL;
    if (state.uncertain || clock.lost)
      return EAGAIN;
    uint64_t since = message->values[0];
    uint64_t version = clock.version;
    /* A retained directory supplies discovery: changing its entries changes
     * that directory's version. Both proofs and workspace captures query only
     * their known objects, independent of unrelated objects in the global map.
     */
    for (unsigned index = 1; index < message->count; index += 3) {
      dev_t device = message->values[index];
      uint64_t ino = message->values[index + 1];
      uint64_t flags = message->values[index + 2];
      uint64_t mode = flags & PI_CHANGE_QUERY_MASK;
      if (!mode || !ino || (mode != PI_CHANGE_QUERY_ENTRY && (flags & ~PI_CHANGE_QUERY_MASK)))
        return EINVAL;
      message->values[index + 2] = 0;
      uint64_t kdev = ((uint64_t)major(device) << 20) | minor(device);
      if (mode == PI_CHANGE_QUERY_ENTRY) {
        struct pi_domain_record key = {(flags & ~0xfULL) | 4ULL, kdev, ino};
        struct pi_object_version object = {0};
        if (read_version(key, &object))
          return errno;
        if (object.version > since || object.active || (object.uncertain & ~(4U | 16U | 32U)))
          message->values[index + 2] = 1 | (object.active || object.uncertain ? 2 : 0);
        continue;
      }
      struct pi_domain_record key = {1, kdev, ino};
      for (unsigned mount = 0; mount < 2; mount++) {
        struct pi_object_version object = {0};
        if (mount)
          key.type = (state.mount_namespace << 32) | 3;
        if (read_version(key, &object))
          return errno;
        if (((flags & PI_CHANGE_QUERY_VERSION) &&
             (object.version > since || object.active || (object.uncertain & ~(4U | 16U | 32U)))) ||
            ((flags & PI_CHANGE_QUERY_NON_ATIME) &&
             (object.non_atime_version > since || object.active || (object.uncertain & ~(4U | 16U | 32U)))) ||
            ((flags & PI_CHANGE_QUERY_BINDING) &&
             (object.binding > since || object.binding_active || (object.uncertain & ~(4U | 16U | 32U)))))
          message->values[index + 2] |=
              1 | ((((flags & (PI_CHANGE_QUERY_VERSION | PI_CHANGE_QUERY_NON_ATIME)) && object.active) ||
                    object.binding_active || object.uncertain || object.binding > since)
                       ? 2
                       : 0);
      }
    }
    struct pi_domain_record key = {2, 0, state.mount_namespace};
    struct pi_object_version mount = {0};
    if (read_version(key, &mount))
      return errno;
    if (mount.version > since || mount.active || mount.uncertain)
      return EAGAIN;
    if (bpf_map_lookup_elem(clock_map, &zero, &clock) ||
        bpf_map_lookup_elem(domain_map, &group->id, &state))
      return errno;
    if (clock.lost || state.uncertain)
      return EAGAIN;
    message->values[0] = version;
    return 0;
  }
  return EINVAL;
}

static void execute_application(struct passwd *user, char **command, const char *socket,
                                pid_t owner) {
  if ((!getuid() &&
       (initgroups(user->pw_name, user->pw_gid) || setgid(user->pw_gid) || setuid(user->pw_uid))) ||
      (owner && (prctl(PR_SET_PDEATHSIG, SIGKILL) || getppid() != owner)) ||
      setenv("HOME", user->pw_dir, 1) ||
      (socket ? setenv("PI_SPEC_DOMAIN_SOCKET", socket, 1) : unsetenv("PI_SPEC_DOMAIN_SOCKET")))
    _exit(70);
  execvp(command[0], command);
  _exit(127);
}

/* Privilege is limited to this foreground owner's cgroups and BPF links. The
 * application retains its original account; unavailable collection disables
 * reuse. */
int main(int argc, char **argv) {
  if (argc == 2 && !strcmp(argv[1], "--version")) {
    puts(PI_DOMAIN_BUILD);
    return 0;
  }
  if (argc < 4 || strcmp(argv[1], "--user") || !*argv[2] ||
      strspn(argv[2], "0123456789") != strlen(argv[2]))
    return 64;
  unsigned long uid = strtoul(argv[2], NULL, 10);
  struct passwd *user = uid && uid <= UINT_MAX ? getpwuid((uid_t)uid) : NULL;
  if (!user || user->pw_uid != uid || (getuid() && getuid() != uid))
    return 64;
  int result = 70;
  int server = -1;
  int status = 0;
  int reaped = 0;
  int group_created = 0;
  int app_group_created = 0;
  int directory_created = 0;
  pid_t application = -1;
  struct bpf_object *object = NULL;
  struct bpf_link *links[PI_DOMAIN_LINKS] = {};
  unsigned link_count = 0;
  struct ring_buffer *events = NULL;
  char binary[PATH_MAX];
  char directory[] = "/tmp/pi-execution-domain-XXXXXX";
  if (getuid())
    goto done;
  ssize_t size = readlink("/proc/self/exe", binary, sizeof(binary) - 7);
  if (size <= 0 || size >= (ssize_t)sizeof(binary) - 7)
    goto done;
  memcpy(binary + size, ".bpf.o", 7);
  object = bpf_object__open_file(binary, NULL);
  if (libbpf_get_error(object)) {
    object = NULL;
    goto done;
  }
  struct bpf_program *backing_mmap = bpf_object__find_program_by_name(object, "map_backing_file");
  if (backing_mmap) {
    struct btf *vmlinux = btf__load_vmlinux_btf();
    int has_backing = vmlinux && !libbpf_get_error(vmlinux) &&
                      btf__find_by_name_kind(vmlinux, "backing_file_mmap", BTF_KIND_FUNC) > 0;
    if (vmlinux && !libbpf_get_error(vmlinux))
      btf__free(vmlinux);
    if (!has_backing)
      bpf_program__set_autoload(backing_mmap, false);
  }
  if (bpf_object__load(object))
    goto done;
  domain_map = bpf_object__find_map_fd_by_name(object, "domains");
  membership_map = bpf_object__find_map_fd_by_name(object, "membership");
  version_map = bpf_object__find_map_fd_by_name(object, "versions");
  mount_version_map = bpf_object__find_map_fd_by_name(object, "mount_versions");
  overflow_map = bpf_object__find_map_fd_by_name(object, "overflow_versions");
  entry_version_map = bpf_object__find_map_fd_by_name(object, "entry_versions");
  clock_map = bpf_object__find_map_fd_by_name(object, "clock");
  /* Anonymous CAS images can outnumber all named inputs in one search. Identify
   * their superblock once and track their writes in a disjoint bounded history. */
  int probe = memfd_create("pi-domain-device", MFD_CLOEXEC);
  struct stat probe_stat;
  if (probe < 0) goto done;
  int inspected = fstat(probe, &probe_stat);
  close(probe);
  if (inspected) goto done;
  memfd_device = ((uint64_t)major(probe_stat.st_dev) << 20) | minor(probe_stat.st_dev);
  struct pi_version_clock initial_clock = {.memfd_device = memfd_device};
  if (bpf_map_update_elem(clock_map, &(unsigned){0}, &initial_clock, BPF_EXIST)) goto done;
  input_query = bpf_object__find_program_by_name(object, "admission_query");
  metadata_call_map = bpf_object__find_map_fd_by_name(object, "metadata_calls");
  unknown_call_map = bpf_object__find_map_fd_by_name(object, "unknown_calls");
  stat_projection_map = bpf_object__find_map_fd_by_name(object, "stat_projections");
  dev_projection_map = bpf_object__find_map_fd_by_name(object, "dev_projections");
#define ENTRY_SYMBOL(name) "security_path_" #name,
#define INODE_SYMBOL(name) "security_inode_" #name,
  const char *entry_symbols[] = {PI_ENTRY_OPERATIONS(ENTRY_SYMBOL)};
  const char *inode_entry_symbols[] = {PI_INODE_ENTRY_OPERATIONS(INODE_SYMBOL)};
  const char *inode_symbols[] = {PI_INODE_OPERATIONS(INODE_SYMBOL)};
  struct bpf_program *program;
  bpf_object__for_each_program(program, object) {
    if (!bpf_program__autoload(program) || program == input_query)
      continue;
    const char **symbols = NULL;
    unsigned count = 1;
    if (!strcmp(bpf_program__name(program), "entries_watch")) {
      symbols = entry_symbols;
      count = sizeof(entry_symbols) / sizeof(*entry_symbols);
    }
    if (!strcmp(bpf_program__name(program), "inode_entries_watch")) {
      symbols = inode_entry_symbols;
      count = sizeof(inode_entry_symbols) / sizeof(*inode_entry_symbols);
    }
    if (!strcmp(bpf_program__name(program), "inodes_watch")) {
      symbols = inode_symbols;
      count = sizeof(inode_symbols) / sizeof(*inode_symbols);
    }
    for (unsigned index = 0; index < count; index++) {
      if (link_count == sizeof(links) / sizeof(*links))
        goto done;
      struct bpf_link *link = symbols ? bpf_program__attach_kprobe(program, false, symbols[index])
                                      : bpf_program__attach(program);
      if (libbpf_get_error(link))
        goto done;
      links[link_count++] = link;
    }
  }
  events = ring_buffer__new(bpf_object__find_map_fd_by_name(object, "metadata_events"),
                            metadata_record, NULL, NULL);
  if (!events)
    goto done;
  snprintf(group_root, sizeof(group_root), "/sys/fs/cgroup/pi-execution-domain-%d", getpid());
  if (mkdir(group_root, 0755))
    goto done;
  group_created = 1;
  cpu_control_enabled = !write_value(group_root, "cgroup.subtree_control", "+cpu");
  io_control_enabled = !write_value(group_root, "cgroup.subtree_control", "+io");
  pids_control_enabled = !write_value(group_root, "cgroup.subtree_control", "+pids");
  snprintf(group_app, sizeof(group_app), "%s/app", group_root);
  if (mkdir(group_app, 0755))
    goto done;
  app_group_created = 1;
  (void)apply_domain_weight(group_app, 0);
  if (!mkdtemp(directory))
    goto done;
  directory_created = 1;
  snprintf(deny_dir_path, sizeof(deny_dir_path), "%s/deny-dir", directory);
  snprintf(deny_file_path, sizeof(deny_file_path), "%s/deny-file", directory);
  if (mkdir(deny_dir_path, 0000) || chmod(deny_dir_path, 0000))
    goto done;
  int dfd = open(deny_file_path, O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0000);
  if (dfd < 0 || fchmod(dfd, 0000)) {
    if (dfd >= 0) close(dfd);
    goto done;
  }
  close(dfd);
  if (chown(directory, user->pw_uid, user->pw_gid))
    goto done;
  struct sockaddr_un address = {.sun_family = AF_UNIX};
  snprintf(address.sun_path, sizeof(address.sun_path), "%s/control", directory);
  server = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
  if (server < 0 || bind(server, (struct sockaddr *)&address, sizeof(address)) ||
      chmod(address.sun_path, 0600) || chown(address.sun_path, user->pw_uid, user->pw_gid) ||
      listen(server, PI_DOMAIN_SERVER_BACKLOG))
    goto done;
  signal(SIGTERM, stop);
  signal(SIGINT, stop);
  signal(SIGHUP, stop);
  signal(SIGPIPE, SIG_IGN);
  pid_t owner = getpid();
  application = fork();
  if (!application) {
    if (write_value(group_app, "cgroup.procs", "0"))
      _exit(70);
    execute_application(user, argv + 3, address.sun_path, owner);
  }
  if (application < 0)
    goto done;
  while (!stopped) {
    pid_t completed = waitpid(application, &status, WNOHANG);
    if (completed == application) {
      reaped = 1;
      result = WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
      break;
    }
    if (completed < 0 && errno != EINTR)
      break;
    struct pollfd ready[2 + PI_DOMAIN_LIMIT];
    unsigned kill_group_idx[PI_DOMAIN_LIMIT];
    nfds_t nfds = 2;
    ready[0] = (struct pollfd){.fd = server, .events = POLLIN};
    ready[1] = (struct pollfd){.fd = ring_buffer__epoll_fd(events), .events = POLLIN};
    for (unsigned i = 0; i < PI_DOMAIN_LIMIT; i++) {
      if (groups[i].id && groups[i].kill_events_fd) {
        kill_group_idx[nfds - 2] = i;
        ready[nfds++] = (struct pollfd){.fd = groups[i].kill_events_fd - 1, .events = POLLPRI | POLLERR};
      }
    }
    int ready_count = poll(ready, nfds, PI_DOMAIN_POLL_MS);
    if (ready_count < 0) {
      if (errno == EINTR)
        continue;
      break;
    }
    if (ready_count > 0) {
      for (nfds_t k = 2; k < nfds; k++) {
        if (!(ready[k].revents & (POLLPRI | POLLERR | POLLHUP)))
          continue;
        struct domain *g = &groups[kill_group_idx[k - 2]];
        if (!g->id || !g->kill_events_fd)
          continue;
        int efd = g->kill_events_fd - 1;
        char scratch[128];
        ssize_t ignored = pread(efd, scratch, sizeof(scratch), 0);
        (void)ignored;
        unsigned long long populated = 1;
        if (!read_cgroup_populated(g->path, &populated) && populated == 0) {
          close(efd);
          g->kill_events_fd = 0;
          domain_notify(g, 2);
        } else if (ready[k].revents & POLLHUP) {
          close(efd);
          g->kill_events_fd = 0;
        }
      }
    }
    if (ring_buffer__consume(events) < 0)
      break;
    if (!ready_count || !(ready[0].revents & POLLIN))
      continue;
    int connection = accept4(server, NULL, NULL, SOCK_CLOEXEC);
    if (connection < 0)
      continue;
    struct timeval timeout = {.tv_sec = PI_DOMAIN_SERVER_MS / 1000,
                              .tv_usec = PI_DOMAIN_SERVER_MS % 1000 * 1000};
    setsockopt(connection, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    struct ucred peer;
    socklen_t length = sizeof(peer);
    struct pi_domain_packet message;
    struct iovec vector = {&message, sizeof(message)};
    struct msghdr response = {.msg_iov = &vector, .msg_iovlen = 1};
    ssize_t received = pi_domain_message(connection, &response, 1);
    int descriptor = -1;
    int error = received < (ssize_t)offsetof(struct pi_domain_packet, values) ||
                        received > (ssize_t)sizeof(message) || message.count > PI_DOMAIN_VALUES ||
                        received != (ssize_t)(offsetof(struct pi_domain_packet, values) +
                                              message.count * sizeof(*message.values)) ||
                        getsockopt(connection, SOL_SOCKET, SO_PEERCRED, &peer, &length) ||
                        length != sizeof(peer) || peer.uid != user->pw_uid
                    ? EINVAL
                    : respond(&message, &peer, application, &descriptor, events);
    if (error) {
      message.operation = UINT_MAX;
      message.count = 0;
      message.domain = (unsigned)error;
    }
    vector.iov_len =
        offsetof(struct pi_domain_packet, values) + message.count * sizeof(*message.values);
    char control[CMSG_SPACE(sizeof(int))];
    if (!error && descriptor >= 0) {
      response.msg_control = control;
      response.msg_controllen = sizeof(control);
      struct cmsghdr *header = CMSG_FIRSTHDR(&response);
      header->cmsg_level = SOL_SOCKET;
      header->cmsg_type = SCM_RIGHTS;
      header->cmsg_len = CMSG_LEN(sizeof(int));
      memcpy(CMSG_DATA(header), &descriptor, sizeof(descriptor));
    }
    (void)pi_domain_message(connection, &response, 0);
    if (!error && descriptor >= 0 && message.operation == PI_DOMAIN_NOTIFY)
      close(descriptor);
    close(connection);
  }
done:
  if (group_created && write_value(group_root, "cgroup.kill", "1"))
    result = 70;
  if (application > 0 && !reaped)
    while (waitpid(application, &status, 0) < 0 && errno == EINTR) {
    }
  for (unsigned index = 0; index < PI_DOMAIN_LIMIT; index++)
    if (retire(&groups[index], NULL))
      result = 70;
  for (unsigned index = 0; index < PI_DOMAIN_LIMIT; index++)
    if (overlays[index].id && retire_overlay(&overlays[index], user->pw_uid))
      result = 70;
  if (app_group_created && remove_group(group_app, NULL))
    result = 70;
  if (group_created && remove_group(group_root, NULL))
    result = 70;
  if (server >= 0)
    close(server);
  if (directory_created) {
    char socket[PATH_MAX];
    snprintf(socket, sizeof(socket), "%s/control", directory);
    unlink(socket);
    if (deny_file_path[0])
      unlink(deny_file_path);
    if (deny_dir_path[0])
      rmdir(deny_dir_path);
    rmdir(directory);
  }
  while (link_count)
    bpf_link__destroy(links[--link_count]);
  ring_buffer__free(events);
  bpf_object__close(object);
  if (application < 0 && !stopped) {
    fprintf(stderr, "pi-speculative-domain: execution domain unavailable (exit=%d), running without PI_SPEC_DOMAIN_SOCKET\n", result);
    execute_application(user, argv + 3, NULL, 0);
  }
  return stopped ? 128 + stopped : result;
}
#endif
