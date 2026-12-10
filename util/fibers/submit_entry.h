// Copyright 2021, Beeri 15.  All rights reserved.
// Author: Roman Gershman (romange@gmail.com)
//

#pragma once

#include <fcntl.h>
#include <liburing/io_uring.h>

#include <cstdint>

namespace util {
namespace fb2 {
class UringProactor;

/**
 * @brief Wraps and prepares SQE for submission.
 *
 * The reason that we need our own prepare interface instead of using default liburing helpers
 * is that we must preserve user_data set by Proactor. Unfortunately, liburing helpers
 * reset it assuming it will be filled after the preparation.
 *
 */
class SubmitEntry {
  io_uring_sqe* sqe_;

 public:
  SubmitEntry() : sqe_(nullptr) {
  }

  void PrepOpenAt(int dfd, const char* path, int flags, mode_t mode) {
    PrepFd(IORING_OP_OPENAT, dfd);
    sqe_->addr = (__u64)path;
    sqe_->open_flags = flags;
    sqe_->len = mode;
  }

  // flags: 0 to remove a file or AT_REMOVEDIR to remove an empty directory.
  void PrepUnlinkAt(int dfd, const char* path, int flags) {
    PrepFd(IORING_OP_UNLINKAT, dfd);
    sqe_->addr = (__u64)path;
    sqe_->unlink_flags = flags;
  }

  // flags: 0 or AT_SYMLINK_FOLLOW to dereference oldpath if it is a symbolic link.
  void PrepLinkAt(int olddfd, const char* oldpath, int newdfd, const char* newpath, int flags) {
    PrepFd(IORING_OP_LINKAT, olddfd);
    sqe_->addr = (__u64)oldpath;
    sqe_->len = newdfd;
    sqe_->addr2 = (__u64)newpath;
    sqe_->hardlink_flags = flags;
  }

  // mask is a bit-OR of POLLXXX flags.
  void PrepPollAdd(int fd, unsigned mask) {
    PrepFd(IORING_OP_POLL_ADD, fd);

#if __BYTE_ORDER == __BIG_ENDIAN
    mask = __swahw32(mask);
#endif
    sqe_->poll32_events = mask;
  }

  void PrepPollRemove(uint64_t uid) {
    PrepFd(IORING_OP_POLL_REMOVE, -1);
    sqe_->addr = uid;
  }

  void PrepAccept(int listen_fd, struct sockaddr* addr, unsigned addrlen, unsigned flags) {
    PrepFd(IORING_OP_ACCEPT, listen_fd);
    sqe_->addr = (__u64)addr;
    sqe_->len = addrlen;
    sqe_->accept_flags = flags;
  }

  void PrepRecv(int fd, void* buf, size_t len, unsigned flags) {
    PrepFd(IORING_OP_RECV, fd);
    sqe_->addr = (__u64)buf;
    sqe_->len = len;
    sqe_->msg_flags = flags;
  }

  void PrepRecvMsg(int fd, const struct msghdr* msg, unsigned flags) {
    PrepFd(IORING_OP_RECVMSG, fd);
    sqe_->addr = (__u64)msg;
    sqe_->len = 1;
    sqe_->msg_flags = flags;
  }

  void PrepRead(int fd, void* buf, unsigned size, size_t offset) {
    PrepFd(IORING_OP_READ, fd);
    sqe_->addr = (__u64)buf;
    sqe_->len = size;
    sqe_->off = offset;
  }

  void PrepReadFixed(int fd, void* buf, unsigned size, size_t offset, uint16_t buf_index) {
    PrepFd(IORING_OP_READ_FIXED, fd);
    sqe_->addr = (__u64)buf;
    sqe_->len = size;
    sqe_->off = offset;
    sqe_->buf_index = buf_index;
  }

  void PrepReadV(int fd, const struct iovec* vec, unsigned nr_vecs, size_t offset, unsigned flags) {
    PrepFd(IORING_OP_READV, fd);
    sqe_->addr = (__u64)vec;
    sqe_->len = nr_vecs;
    sqe_->off = offset;
    sqe_->rw_flags = flags;
  }

  void PrepWrite(int fd, const void* buf, unsigned size, size_t offset, unsigned flags) {
    PrepFd(IORING_OP_WRITE, fd);
    sqe_->addr = (__u64)buf;
    sqe_->len = size;
    sqe_->off = offset;
    sqe_->rw_flags = flags;
  }

  void PrepWriteFixed(int fd, const void* buf, unsigned size, size_t offset, uint16_t buf_index,
                      unsigned flags) {
    PrepFd(IORING_OP_WRITE_FIXED, fd);
    sqe_->addr = (__u64)buf;
    sqe_->len = size;
    sqe_->off = offset;
    sqe_->buf_index = buf_index;
    sqe_->rw_flags = flags;
  }

  void PrepWriteV(int fd, const struct iovec* vec, unsigned nr_vecs, size_t offset,
                  unsigned flags) {
    PrepFd(IORING_OP_WRITEV, fd);
    sqe_->addr = (__u64)vec;
    sqe_->len = nr_vecs;
    sqe_->off = offset;
    sqe_->rw_flags = flags;
  }

  void PrepFallocate(int fd, int mode, off_t offset, off_t len) {
    PrepFd(IORING_OP_FALLOCATE, fd);
    sqe_->off = offset;
    sqe_->len = mode;
    sqe_->addr = uint64_t(len);
  }

  void PrepFadvise(int fd, off_t offset, off_t len, int advice) {
    PrepFd(IORING_OP_FADVISE, fd);
    sqe_->fadvise_advice = advice;
    sqe_->len = len;
    sqe_->off = offset;
  }

  void PrepFSync(int fd, unsigned flags) {
    PrepFd(IORING_OP_FSYNC, fd);
    sqe_->fsync_flags = flags;
  }

  // flags is a bit-OR of SYNC_FILE_RANGE_XXX constants.
  void PrepSyncFileRange(int fd, off_t offset, unsigned len, unsigned flags) {
    PrepFd(IORING_OP_SYNC_FILE_RANGE, fd);
    sqe_->off = offset;
    sqe_->len = len;
    sqe_->sync_range_flags = flags;
  }

  void PrepStatX(const char* filepath, struct statx* stat) {
    // AT_FDCWD is ignored when addr is an absolute path
    PrepFd(IORING_OP_STATX, AT_FDCWD);
    sqe_->off = reinterpret_cast<uint64_t>(stat);
    sqe_->addr = reinterpret_cast<unsigned long>(filepath);
    // mask
    sqe_->len = STATX_BASIC_STATS;
    sqe_->statx_flags = 0;
  }

  void PrepSend(int fd, const void* buf, size_t len, unsigned flags) {
    PrepFd(IORING_OP_SEND, fd);
    sqe_->addr = (__u64)buf;
    sqe_->len = len;
    sqe_->msg_flags = flags;
  }

  // Zero-copy send: the kernel posts a notification CQE once it no longer reads the pages.
  void PrepSendZc(int fd, const void* buf, size_t len, unsigned flags, uint16_t zc_flags) {
    PrepSend(fd, buf, len, flags);
    sqe_->opcode = IORING_OP_SEND_ZC;
    sqe_->ioprio = zc_flags;
  }

  void PrepSendMsg(int fd, const struct msghdr* msg, unsigned flags) {
    PrepFd(IORING_OP_SENDMSG, fd);
    sqe_->addr = (__u64)msg;
    sqe_->len = 1;
    sqe_->msg_flags = flags;
  }

  // Zero-copy sendmsg: the kernel posts a notification CQE once it no longer reads the pages.
  void PrepSendMsgZc(int fd, const struct msghdr* msg, unsigned flags, uint16_t zc_flags) {
    PrepSendMsg(fd, msg, flags);
    sqe_->opcode = IORING_OP_SENDMSG_ZC;
    sqe_->ioprio = zc_flags;
  }

  void PrepConnect(int fd, const struct sockaddr* addr, socklen_t addrlen) {
    PrepFd(IORING_OP_CONNECT, fd);
    sqe_->addr = (__u64)addr;
    sqe_->len = 0;
    sqe_->off = addrlen;
  }

  void PrepClose(int fd) {
    PrepFd(IORING_OP_CLOSE, fd);
  }

  void PrepTimeout(const timespec* ts, bool is_abs) {
    PrepFd(IORING_OP_TIMEOUT, -1);
    sqe_->addr = (__u64)ts;
    sqe_->len = 1;
    sqe_->timeout_flags = (is_abs ? IORING_TIMEOUT_ABS : 0);
  }

  void PrepTimeoutRemove(unsigned long long userdata) {
    PrepFd(IORING_OP_TIMEOUT_REMOVE, -1);
    sqe_->addr = userdata;
    sqe_->timeout_flags = 0;
  }

  // Sets up link timeout with relative timespec.
  void PrepLinkTimeout(const timespec* ts) {
    PrepFd(IORING_OP_LINK_TIMEOUT, -1);
    sqe_->addr = (__u64)ts;
    sqe_->len = 1;
    sqe_->timeout_flags = 0;
  }

  // how is either: SHUT_RD, SHUT_WR or SHUT_RDWR.
  void PrepShutdown(int fd, int how) {
    PrepFd(IORING_OP_SHUTDOWN, fd);
    sqe_->len = how;
  }

  void PrepMsgRing(int fd, unsigned int len, uint64_t data) {
    PrepFd(IORING_OP_MSG_RING, fd);
    sqe_->len = len;
    sqe_->off = data;
    sqe_->rw_flags = 0;
  }

  void PrepCancelFd(int fd, unsigned flags) {
    PrepFd(IORING_OP_ASYNC_CANCEL, fd);
    sqe_->cancel_flags = flags | IORING_ASYNC_CANCEL_FD;
  }

  void PrepMadvise(void* addr, off_t len, int advice) {
    PrepFd(IORING_OP_MADVISE, -1);
    sqe_->addr = (__u64)addr;
    sqe_->len = len;
    sqe_->fadvise_advice = advice;
  }

  void PrepNOP() {
    PrepFd(IORING_OP_NOP, -1);
  }

  io_uring_sqe* sqe() {
    return sqe_;
  }

  // Used only by Proactor.
  explicit SubmitEntry(io_uring_sqe* sqe) : sqe_(sqe) {
  }

 private:
  void PrepFd(int op, int fd) {
    sqe_->opcode = op;
    sqe_->fd = fd;
  }
};

}  // namespace fb2
}  // namespace util
