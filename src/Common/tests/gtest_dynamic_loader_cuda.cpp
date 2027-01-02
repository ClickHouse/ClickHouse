#include <gtest/gtest.h>

/// The loader is built only on Linux for x86-64 and AArch64 (see `src/CMakeLists.txt`).
#if defined(OS_LINUX) && defined(__x86_64__)

#include <Common/DynamicLoader/DynamicLoader.h>
#include <Common/Exception.h>
#include <base/clickhouseGetEnv.h>

#include <atomic>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <dirent.h>
#include <fcntl.h>
#include <pthread.h>
#include <sys/mman.h>
#include <sys/stat.h>

/// The shims below must carry the exact names and C signatures of glibc entry points.
#pragma clang diagnostic ignored "-Wreserved-identifier"
#pragma clang diagnostic ignored "-Wmissing-prototypes"
#pragma clang diagnostic ignored "-Wmissing-format-attribute"
#pragma clang diagnostic ignored "-Wformat-nonliteral"

/** An experiment: can a statically linked ClickHouse binary (musl, static-pie) use the NVIDIA CUDA driver?
  *
  * The driver (`libcuda.so.1`) and its PTX JIT compiler are built against glibc. Instead of loading glibc's
  * `libc.so.6` (which our loader cannot do), we skip the glibc libraries and serve their imports from the C
  * runtime of the host itself (musl), with small shims for glibc-only entry points. So there is only one C runtime
  * in the process: one heap (jemalloc), one thread pointer, one set of threads. The `dlopen` family is routed
  * back to our loader, so that the driver can load its own helper libraries.
  *
  * This works only because both C runtimes use the same (kernel-defined) layouts of the structures that cross the
  * boundary on x86-64: `struct stat`, `struct dirent`, `struct sigaction`, `pthread_*_t`, `sem_t`, `jmp_buf`.
  *
  * Like every other library in the program, the driver gets the host's `getenv`, which reports no variables (see
  * `base/base/clickhouseGetEnv.h`), so variables such as `CUDA_VISIBLE_DEVICES` do not affect it.
  */

namespace
{

using DB::DynamicLinker::DynamicLoader;
using DB::DynamicLinker::LoadedLibrary;

/// The glibc libraries that the host replaces with its own C runtime.
const std::vector<std::string> glibc_libraries
    = {"libc.so.6", "libm.so.6", "libdl.so.2", "libpthread.so.0", "librt.so.1", "ld-linux-x86-64.so.2"};

}

/// The addresses of the host's own functions and variables, taken by their symbol names: every symbol that musl
/// exports, because the driver looks up functions it does not import with `dlsym(dlopen(nullptr), ...)`. The
/// functions that ClickHouse bans as thread-unsafe (see `base/harmful`) are traps: a call prints the name and aborts. The declared type does not
/// matter: only the address is used, and this avoids all the overloads that C++ headers add to C functions.
#define DECLARE_HOST_FUNCTION(name) extern "C" void host_function_##name() __asm__(#name);
#define HOST_FUNCTIONS(M) \
    M(a64l) M(abort) M(abs) M(accept) M(accept4) M(access) \
    M(acct) M(acos) M(acosf) M(acosh) M(acoshf) M(acoshl) \
    M(acosl) M(addmntent) M(adjtime) M(adjtimex) M(aio_cancel) M(aio_error) \
    M(aio_fsync) M(aio_read) M(aio_return) M(aio_suspend) M(aio_write) M(alarm) \
    M(aligned_alloc) M(alphasort) M(arch_prctl) M(asctime_r) M(asin) M(asinf) \
    M(asinh) M(asinhf) M(asinhl) M(asinl) M(asprintf) M(__assert_fail) \
    M(atan) M(atan2) M(atan2f) M(atan2l) M(atanf) M(atanh) \
    M(atanhf) M(atanhl) M(atanl) M(atexit) M(atof) M(atoi) \
    M(atol) M(atoll) M(at_quick_exit) M(bcmp) M(bcopy) M(bind) \
    M(bindtextdomain) M(bind_textdomain_codeset) M(brk) M(bsd_signal) M(bsearch) M(btowc) \
    M(bzero) M(c16rtomb) M(c32rtomb) M(cabs) M(cabsf) M(cabsl) \
    M(cacos) M(cacosf) M(cacosh) M(cacoshf) M(cacoshl) M(cacosl) \
    M(calloc) M(capget) M(capset) M(carg) M(cargf) M(cargl) \
    M(casin) M(casinf) M(casinh) M(casinhf) M(casinhl) M(casinl) \
    M(catan) M(catanf) M(catanh) M(catanhf) M(catanhl) M(catanl) \
    M(catclose) M(catopen) M(cbrt) M(cbrtf) M(cbrtl) M(ccos) \
    M(ccosf) M(ccosh) M(ccoshf) M(ccoshl) M(ccosl) M(ceil) \
    M(ceilf) M(ceill) M(cexp) M(cexpf) M(cexpl) M(cfgetispeed) \
    M(cfgetospeed) M(cfmakeraw) M(cfsetispeed) M(cfsetospeed) M(cfsetspeed) M(chdir) \
    M(chmod) M(chown) M(chroot) M(cimag) M(cimagf) M(cimagl) \
    M(clearerr) M(clearerr_unlocked) M(clock) M(clock_adjtime) M(clock_getcpuclockid) M(clock_getres) \
    M(clock_gettime) M(clock_nanosleep) M(clock_settime) M(clog) M(clogf) M(clogl) \
    M(clone) M(close) M(closedir) M(closelog) M(confstr) M(conj) \
    M(conjf) M(conjl) M(connect) M(copy_file_range) M(copysign) M(copysignf) \
    M(copysignl) M(cos) M(cosf) M(cosh) M(coshf) M(coshl) \
    M(cosl) M(cpow) M(cpowf) M(cpowl) M(cproj) M(cprojf) \
    M(cprojl) M(creal) M(crealf) M(creall) M(creat) M(crypt_r) \
    M(csin) M(csinf) M(csinh) M(csinhf) M(csinhl) M(csinl) \
    M(csqrt) M(csqrtf) M(csqrtl) M(ctan) M(ctanf) M(ctanh) \
    M(ctanhf) M(ctanhl) M(ctanl) M(ctermid) M(ctime_r) M(__ctype_get_mb_cur_max) \
    M(__cxa_atexit) M(daemon) M(dcgettext) M(dcngettext) M(delete_module) M(dgettext) \
    M(difftime) M(dirfd) M(div) M(dn_comp) M(dn_expand) M(dngettext) \
    M(dn_skipname) M(dprintf) M(drem) M(dremf) M(dup) M(dup2) \
    M(dup3) M(__duplocale) M(duplocale) M(eaccess) M(endmntent) M(endspent) \
    M(endusershell) M(epoll_create) M(epoll_create1) M(epoll_ctl) M(epoll_pwait) M(epoll_wait) \
    M(erf) M(erfc) M(erfcf) M(erfcl) M(erff) M(erfl) \
    M(err) M(__errno_location) M(errx) M(ether_aton_r) M(ether_hostton) M(ether_line) \
    M(ether_ntoa_r) M(ether_ntohost) M(euidaccess) M(eventfd) M(eventfd_read) M(eventfd_write) \
    M(execl) M(execle) M(execlp) M(execv) M(execve) M(execvp) \
    M(execvpe) M(_exit) M(exit) M(_Exit) M(exp) M(exp10) \
    M(exp10f) M(exp10l) M(exp2) M(exp2f) M(exp2l) M(expf) \
    M(expl) M(explicit_bzero) M(expm1) M(expm1f) M(expm1l) M(fabs) \
    M(fabsf) M(fabsl) M(faccessat) M(fallocate) M(fanotify_init) M(fanotify_mark) \
    M(fchdir) M(fchmod) M(fchmodat) M(fchown) M(fchownat) M(fclose) \
    M(fcntl) M(fdatasync) M(fdim) M(fdimf) M(fdiml) M(fdopen) \
    M(fdopendir) M(feclearexcept) M(fegetenv) M(fegetexceptflag) M(fegetround) M(feholdexcept) \
    M(feof) M(feof_unlocked) M(feraiseexcept) M(ferror) M(ferror_unlocked) M(fesetenv) \
    M(fesetexceptflag) M(fesetround) M(fetestexcept) M(feupdateenv) M(fexecve) M(fflush) \
    M(fflush_unlocked) M(ffs) M(ffsl) M(ffsll) M(fgetc) M(fgetc_unlocked) \
    M(fgetln) M(fgetpos) M(fgets) M(fgets_unlocked) M(fgetwc) M(fgetwc_unlocked) \
    M(fgetws) M(fgetws_unlocked) M(fgetxattr) M(fileno) M(fileno_unlocked) M(_fini) \
    M(finite) M(finitef) M(flistxattr) M(flock) M(flockfile) M(floor) \
    M(floorf) M(floorl) M(_flushlbf) M(fma) M(fmaf) M(fmal) \
    M(fmax) M(fmaxf) M(fmaxl) M(fmemopen) M(fmin) M(fminf) \
    M(fminl) M(fmod) M(fmodf) M(fmodl) M(fmtmsg) M(fnmatch) \
    M(fopen) M(fopencookie) M(fork) M(_Fork) M(forkpty) M(fpathconf) \
    M(fprintf) M(fpurge) M(fputc) M(fputc_unlocked) M(fputs) M(fputs_unlocked) \
    M(fputwc) M(fputwc_unlocked) M(fputws) M(fputws_unlocked) M(fread) M(fread_unlocked) \
    M(free) M(freeaddrinfo) M(freeifaddrs) M(__freelocale) M(freelocale) M(fremovexattr) \
    M(freopen) M(frexp) M(frexpf) M(frexpl) M(fscanf) M(fseek) \
    M(fseeko) M(fsetpos) M(fsetxattr) M(fstat) M(fstatat) M(fstatfs) \
    M(fstatvfs) M(fsync) M(ftell) M(ftello) M(ftime) M(ftok) \
    M(ftruncate) M(ftrylockfile) M(funlockfile) M(futimens) M(futimes) M(futimesat) \
    M(fwide) M(fwprintf) M(fwrite) M(fwrite_unlocked) M(fwscanf) M(gai_strerror) \
    M(gcvt) M(getaddrinfo) M(getauxval) M(get_avphys_pages) M(getc) M(getchar) \
    M(get_current_dir_name) M(getcwd) M(getdelim) M(getdents) M(getdomainname) M(getdtablesize) \
    M(getegid) M(getentropy) M(getenv) M(geteuid) M(getgid) M(getgrgid_r) \
    M(getgrnam_r) M(getgrouplist) M(getgroups) M(gethostbyaddr_r) M(gethostbyname2_r) M(gethostbyname_r) \
    M(gethostid) M(gethostname) M(getifaddrs) M(getitimer) M(getline) M(getloadavg) \
    M(getlogin_r) M(getmntent_r) M(getnameinfo) M(get_nprocs) M(get_nprocs_conf) M(getpagesize) \
    M(getpeername) M(getpgid) M(getpgrp) M(get_phys_pages) M(getpid) M(getppid) \
    M(getpriority) M(getpwnam_r) M(getpwuid_r) M(getrandom) M(getresgid) M(getresuid) \
    M(getrlimit) M(getrusage) M(gets) M(getservbyname_r) M(getservbyport_r) M(getsid) \
    M(getsockname) M(getsockopt) M(getspnam_r) M(getsubopt) M(gettext) M(gettid) \
    M(gettimeofday) M(getuid) M(getusershell) M(getw) M(getwc) M(getwchar) \
    M(getwc_unlocked) M(getxattr) M(glob) M(globfree) M(gmtime_r) M(grantpt) \
    M(hasmntopt) M(hcreate_r) M(hdestroy_r) M(herror) M(hsearch_r) M(hstrerror) \
    M(htonl) M(htons) M(hypot) M(hypotf) M(hypotl) M(iconv) \
    M(iconv_close) M(iconv_open) M(if_freenameindex) M(if_indextoname) M(if_nameindex) M(if_nametoindex) \
    M(ilogb) M(ilogbf) M(ilogbl) M(imaxabs) M(imaxdiv) M(index) \
    M(inet_addr) M(inet_aton) M(inet_lnaof) M(inet_makeaddr) M(inet_netof) M(inet_network) \
    M(inet_ntop) M(inet_pton) M(_init) M(initgroups) M(init_module) M(inotify_add_watch) \
    M(inotify_init) M(inotify_init1) M(inotify_rm_watch) M(insque) M(ioctl) M(_IO_feof_unlocked) \
    M(_IO_ferror_unlocked) M(_IO_getc_unlocked) M(ioperm) M(iopl) M(_IO_putc_unlocked) M(isalnum) \
    M(isalnum_l) M(isalpha) M(isalpha_l) M(isascii) M(isastream) M(isatty) \
    M(isblank) M(isblank_l) M(iscntrl) M(iscntrl_l) M(isdigit) M(isdigit_l) \
    M(isgraph) M(isgraph_l) M(islower) M(islower_l) M(isprint) M(isprint_l) \
    M(ispunct) M(ispunct_l) M(issetugid) M(isspace) M(isspace_l) M(isupper) \
    M(isupper_l) M(iswalnum) M(iswalnum_l) M(iswalpha) M(iswalpha_l) M(iswblank) \
    M(iswblank_l) M(iswcntrl) M(iswcntrl_l) M(iswctype) M(__iswctype_l) M(iswctype_l) \
    M(iswdigit) M(iswdigit_l) M(iswgraph) M(iswgraph_l) M(iswlower) M(iswlower_l) \
    M(iswprint) M(iswprint_l) M(iswpunct) M(iswpunct_l) M(iswspace) M(iswspace_l) \
    M(iswupper) M(iswupper_l) M(iswxdigit) M(iswxdigit_l) M(isxdigit) M(isxdigit_l) \
    M(j0) M(j0f) M(j1) M(j1f) M(jn) M(jnf) \
    M(kill) M(killpg) M(klogctl) M(labs) M(lchmod) M(lchown) \
    M(lckpwdf) M(ldexp) M(ldexpf) M(ldexpl) M(ldiv) M(lfind) \
    M(lgammaf_r) M(lgammal_r) M(lgamma_r) M(lgetxattr) M(link) M(linkat) \
    M(lio_listio) M(listen) M(listxattr) M(llabs) M(lldiv) M(llistxattr) \
    M(llrint) M(llrintf) M(llrintl) M(llround) M(llroundf) M(llroundl) \
    M(localtime_r) M(lockf) M(log) M(log10) M(log10f) M(log10l) \
    M(log1p) M(log1pf) M(log1pl) M(log2) M(log2f) M(log2l) \
    M(logb) M(logbf) M(logbl) M(logf) M(logl) M(_longjmp) \
    M(longjmp) M(lremovexattr) M(lrint) M(lrintf) M(lrintl) M(lround) \
    M(lroundf) M(lroundl) M(lsearch) M(lseek) M(lsetxattr) M(lstat) \
    M(lutimes) M(madvise) M(malloc) M(malloc_usable_size) M(mbrtoc16) M(mbrtoc32) \
    M(mbsinit) M(mbstowcs) M(mbtowc) M(memalign) M(membarrier) M(memccpy) \
    M(memchr) M(memcmp) M(memcpy) M(memfd_create) M(memmem) M(memmove) \
    M(mempcpy) M(memrchr) M(memset) M(mincore) M(mkdir) M(mkdirat) \
    M(mkdtemp) M(mkfifo) M(mkfifoat) M(mknod) M(mknodat) M(mkostemp) \
    M(mkostemps) M(mkstemp) M(mkstemps) M(mktemp) M(mktime) M(mlock) \
    M(mlock2) M(mlockall) M(mmap) M(modf) M(modff) M(modfl) \
    M(mount) M(mprotect) M(mremap) M(msgctl) M(msgget) M(msgrcv) \
    M(msgsnd) M(msync) M(munlock) M(munlockall) M(munmap) M(name_to_handle_at) \
    M(nan) M(nanf) M(nanl) M(nanosleep) M(nearbyint) M(nearbyintf) \
    M(nearbyintl) M(__newlocale) M(newlocale) M(nextafter) M(nextafterf) M(nextafterl) \
    M(nexttoward) M(nexttowardf) M(nexttowardl) M(ngettext) M(nice) M(__nl_langinfo_l) \
    M(nl_langinfo_l) M(ns_get16) M(ns_get32) M(ns_initparse) M(ns_name_uncompress) M(ns_parserr) \
    M(ns_put16) M(ns_put32) M(ns_skiprr) M(ntohl) M(ntohs) M(open) \
    M(openat) M(open_by_handle_at) M(opendir) M(openlog) M(open_memstream) M(openpty) \
    M(open_wmemstream) M(pathconf) M(pause) M(pclose) M(perror) M(personality) \
    M(pipe) M(pipe2) M(pivot_root) M(poll) M(popen) M(posix_close) \
    M(posix_fadvise) M(posix_fallocate) M(posix_getdents) M(posix_madvise) M(posix_memalign) M(posix_openpt) \
    M(posix_spawn) M(posix_spawnattr_destroy) M(posix_spawnattr_getflags) M(posix_spawnattr_getpgroup) M(posix_spawnattr_getschedparam) M(posix_spawnattr_getschedpolicy) \
    M(posix_spawnattr_getsigdefault) M(posix_spawnattr_getsigmask) M(posix_spawnattr_init) M(posix_spawnattr_setflags) M(posix_spawnattr_setpgroup) M(posix_spawnattr_setschedparam) \
    M(posix_spawnattr_setschedpolicy) M(posix_spawnattr_setsigdefault) M(posix_spawnattr_setsigmask) M(posix_spawn_file_actions_addchdir_np) M(posix_spawn_file_actions_addclose) M(posix_spawn_file_actions_adddup2) \
    M(posix_spawn_file_actions_addfchdir_np) M(posix_spawn_file_actions_addopen) M(posix_spawn_file_actions_destroy) M(posix_spawn_file_actions_init) M(posix_spawnp) M(pow) \
    M(pow10) M(pow10f) M(pow10l) M(powf) M(powl) M(ppoll) \
    M(prctl) M(pread) M(preadv) M(preadv2) M(printf) M(prlimit) \
    M(process_vm_readv) M(process_vm_writev) M(pselect) M(psiginfo) M(psignal) M(pthread_atfork) \
    M(pthread_attr_destroy) M(pthread_attr_getdetachstate) M(pthread_attr_getguardsize) M(pthread_attr_getinheritsched) M(pthread_attr_getschedparam) M(pthread_attr_getschedpolicy) \
    M(pthread_attr_getscope) M(pthread_attr_getstack) M(pthread_attr_getstacksize) M(pthread_attr_init) M(pthread_attr_setdetachstate) M(pthread_attr_setguardsize) \
    M(pthread_attr_setinheritsched) M(pthread_attr_setschedparam) M(pthread_attr_setschedpolicy) M(pthread_attr_setscope) M(pthread_attr_setstack) M(pthread_attr_setstacksize) \
    M(pthread_barrierattr_destroy) M(pthread_barrierattr_getpshared) M(pthread_barrierattr_init) M(pthread_barrierattr_setpshared) M(pthread_barrier_destroy) M(pthread_barrier_init) \
    M(pthread_barrier_wait) M(pthread_cancel) M(_pthread_cleanup_pop) M(_pthread_cleanup_push) M(pthread_condattr_destroy) M(pthread_condattr_getclock) \
    M(pthread_condattr_getpshared) M(pthread_condattr_init) M(pthread_condattr_setclock) M(pthread_condattr_setpshared) M(pthread_cond_broadcast) M(pthread_cond_destroy) \
    M(pthread_cond_init) M(pthread_cond_signal) M(pthread_cond_timedwait) M(pthread_cond_wait) M(pthread_detach) M(pthread_equal) \
    M(pthread_exit) M(pthread_getaffinity_np) M(pthread_getattr_default_np) M(pthread_getattr_np) M(pthread_getconcurrency) M(pthread_getcpuclockid) \
    M(pthread_getname_np) M(pthread_getschedparam) M(pthread_getspecific) M(pthread_join) M(__pthread_key_create) M(pthread_key_create) \
    M(pthread_key_delete) M(pthread_kill) M(pthread_mutexattr_destroy) M(pthread_mutexattr_getprotocol) M(pthread_mutexattr_getpshared) M(pthread_mutexattr_getrobust) \
    M(pthread_mutexattr_gettype) M(pthread_mutexattr_init) M(pthread_mutexattr_setprotocol) M(pthread_mutexattr_setpshared) M(pthread_mutexattr_setrobust) M(pthread_mutexattr_settype) \
    M(pthread_mutex_consistent) M(pthread_mutex_destroy) M(pthread_mutex_getprioceiling) M(pthread_mutex_init) M(pthread_mutex_lock) M(pthread_mutex_setprioceiling) \
    M(pthread_mutex_timedlock) M(pthread_mutex_trylock) M(pthread_mutex_unlock) M(pthread_once) M(pthread_rwlockattr_destroy) M(pthread_rwlockattr_getpshared) \
    M(pthread_rwlockattr_init) M(pthread_rwlockattr_setpshared) M(pthread_rwlock_destroy) M(pthread_rwlock_init) M(pthread_rwlock_rdlock) M(pthread_rwlock_timedrdlock) \
    M(pthread_rwlock_timedwrlock) M(pthread_rwlock_tryrdlock) M(pthread_rwlock_trywrlock) M(pthread_rwlock_unlock) M(pthread_rwlock_wrlock) M(pthread_self) \
    M(pthread_setaffinity_np) M(pthread_setattr_default_np) M(pthread_setcancelstate) M(pthread_setcanceltype) M(pthread_setconcurrency) M(pthread_setname_np) \
    M(pthread_setschedparam) M(pthread_setschedprio) M(pthread_setspecific) M(pthread_sigmask) M(pthread_spin_destroy) M(pthread_spin_init) \
    M(pthread_spin_lock) M(pthread_spin_trylock) M(pthread_spin_unlock) M(pthread_testcancel) M(pthread_timedjoin_np) M(pthread_tryjoin_np) \
    M(ptrace) M(ptsname_r) M(putc) M(putchar) M(putgrent) M(putpwent) \
    M(puts) M(putspent) M(putw) M(putwc) M(putwchar) M(putwc_unlocked) \
    M(pwrite) M(pwritev) M(pwritev2) M(qsort) M(qsort_r) M(quick_exit) \
    M(quotactl) M(raise) M(rand_r) M(read) M(readahead) M(readdir) \
    M(readdir_r) M(readlink) M(readlinkat) M(readv) M(realloc) M(reallocarray) \
    M(realpath) M(reboot) M(recv) M(recvfrom) M(recvmmsg) M(recvmsg) \
    M(regcomp) M(regerror) M(regexec) M(regfree) M(remainder) M(remainderf) \
    M(remainderl) M(remap_file_pages) M(remove) M(removexattr) M(remque) M(remquo) \
    M(remquof) M(remquol) M(rename) M(renameat) M(renameat2) M(res_init) \
    M(res_mkquery) M(res_query) M(res_querydomain) M(res_search) M(res_send) M(rewind) \
    M(rewinddir) M(rindex) M(rint) M(rintf) M(rintl) M(rmdir) \
    M(round) M(roundf) M(roundl) M(sbrk) M(scalb) M(scalbf) \
    M(scalbln) M(scalblnf) M(scalblnl) M(scalbn) M(scalbnf) M(scalbnl) \
    M(scandir) M(scanf) M(sched_getaffinity) M(sched_getcpu) M(sched_getparam) M(sched_get_priority_max) \
    M(sched_get_priority_min) M(sched_getscheduler) M(sched_rr_get_interval) M(sched_setaffinity) M(sched_setparam) M(sched_setscheduler) \
    M(sched_yield) M(secure_getenv) M(seekdir) M(select) M(sem_close) M(semctl) \
    M(sem_destroy) M(semget) M(sem_getvalue) M(sem_init) M(semop) M(sem_open) \
    M(sem_post) M(semtimedop) M(sem_timedwait) M(sem_trywait) M(sem_unlink) M(sem_wait) \
    M(send) M(sendfile) M(sendmmsg) M(sendmsg) M(sendto) M(setbuf) \
    M(setbuffer) M(setdomainname) M(setegid) M(setenv) M(seteuid) M(setfsgid) \
    M(setfsuid) M(setgid) M(setgroups) M(sethostname) M(setitimer) M(_setjmp) \
    M(setjmp) M(setlinebuf) M(setlocale) M(setmntent) M(setns) M(setpgid) \
    M(setpgrp) M(setpriority) M(setregid) M(setresgid) M(setresuid) M(setreuid) \
    M(setrlimit) M(setsid) M(setsockopt) M(setspent) M(settimeofday) M(setuid) \
    M(setusershell) M(setvbuf) M(setxattr) M(shmat) M(shmctl) M(shmdt) \
    M(shmget) M(shm_open) M(shm_unlink) M(shutdown) M(sigaction) M(sigaddset) \
    M(sigaltstack) M(sigandset) M(sigdelset) M(sigemptyset) M(sigfillset) M(sighold) \
    M(sigignore) M(sigisemptyset) M(sigismember) M(siglongjmp) M(signal) M(signalfd) \
    M(significand) M(significandf) M(sigorset) M(sigpending) M(sigprocmask) M(sigqueue) \
    M(sigrelse) M(sigset) M(sigsetjmp) M(sigtimedwait) M(sigwait) M(sigwaitinfo) \
    M(sin) M(sincos) M(sincosf) M(sincosl) M(sinf) M(sinh) \
    M(sinhf) M(sinhl) M(sinl) M(snprintf) M(sockatmark) M(socket) \
    M(socketpair) M(splice) M(sprintf) M(sqrt) M(sqrtf) M(sqrtl) \
    M(srand) M(sscanf) M(__stack_chk_fail) M(stat) M(statfs) M(statvfs) \
    M(statx) M(stime) M(stpcpy) M(stpncpy) M(strcasecmp) M(strcasecmp_l) \
    M(strcasestr) M(strcat) M(strchr) M(strchrnul) M(strcmp) M(strcoll) \
    M(__strcoll_l) M(strcoll_l) M(strcpy) M(strcspn) M(strdup) M(strerror) \
    M(strerror_l) M(strfmon) M(strfmon_l) M(strftime) M(__strftime_l) M(strftime_l) \
    M(strlcat) M(strlcpy) M(strlen) M(strncasecmp) M(strncasecmp_l) M(strncat) \
    M(strncmp) M(strncpy) M(strndup) M(strnlen) M(strpbrk) M(strptime) \
    M(strrchr) M(strsep) M(strsignal) M(strspn) M(strstr) M(strtod) \
    M(__strtod_l) M(strtod_l) M(strtof) M(__strtof_l) M(strtof_l) M(strtoimax) \
    M(strtok_r) M(strtol) M(strtold) M(strtold_l) M(strtoll) M(strtoul) \
    M(strtoull) M(strtoumax) M(strverscmp) M(strxfrm) M(__strxfrm_l) M(strxfrm_l) \
    M(swab) M(swapoff) M(swapon) M(swprintf) M(swscanf) M(symlink) \
    M(symlinkat) M(sync) M(sync_file_range) M(syncfs) M(syscall) M(sysconf) \
    M(sysinfo) M(syslog) M(tan) M(tanf) M(tanh) M(tanhf) \
    M(tanhl) M(tanl) M(tcdrain) M(tcflush) M(tcgetattr) M(tcgetpgrp) \
    M(tcgetsid) M(tcgetwinsize) M(tcsetattr) M(tcsetpgrp) M(tcsetwinsize) M(tdelete) \
    M(tdestroy) M(tee) M(telldir) M(tempnam) M(textdomain) M(tfind) \
    M(tgamma) M(tgammaf) M(tgammal) M(time) M(timegm) M(timer_create) \
    M(timer_delete) M(timerfd_create) M(timerfd_gettime) M(timerfd_settime) M(timer_getoverrun) M(timer_gettime) \
    M(timer_settime) M(times) M(timespec_get) M(__tls_get_addr) M(tmpfile) M(toascii) \
    M(tolower) M(tolower_l) M(toupper) M(toupper_l) M(towctrans) M(towctrans_l) \
    M(towlower) M(__towlower_l) M(towlower_l) M(towupper) M(__towupper_l) M(towupper_l) \
    M(trunc) M(truncate) M(truncf) M(truncl) M(tsearch) M(ttyname_r) \
    M(tzset) M(ualarm) M(ulckpwdf) M(ulimit) M(umask) M(umount) \
    M(umount2) M(uname) M(ungetc) M(ungetwc) M(unlink) M(unlinkat) \
    M(unlockpt) M(unshare) M(updwtmpx) M(__uselocale) M(uselocale) M(usleep) \
    M(utime) M(utimensat) M(utimes) M(valloc) M(vasprintf) M(vdprintf) \
    M(verr) M(verrx) M(versionsort) M(vfork) M(vfprintf) M(vfscanf) \
    M(vfwprintf) M(vfwscanf) M(vhangup) M(vmsplice) M(vprintf) M(vscanf) \
    M(vsnprintf) M(vsprintf) M(vsscanf) M(vswprintf) M(vswscanf) M(vsyslog) \
    M(vwarn) M(vwarnx) M(vwprintf) M(vwscanf) M(wait) M(wait3) \
    M(wait4) M(waitid) M(waitpid) M(warn) M(warnx) M(wcpcpy) \
    M(wcpncpy) M(wcrtomb) M(wcscasecmp) M(wcscasecmp_l) M(wcscat) M(wcschr) \
    M(wcscmp) M(wcscoll) M(__wcscoll_l) M(wcscoll_l) M(wcscpy) M(wcscspn) \
    M(wcsdup) M(wcsftime) M(__wcsftime_l) M(wcsftime_l) M(wcslen) M(wcsncasecmp) \
    M(wcsncasecmp_l) M(wcsncat) M(wcsncmp) M(wcsncpy) M(wcsnlen) M(wcspbrk) \
    M(wcsrchr) M(wcsspn) M(wcsstr) M(wcstod) M(wcstof) M(wcstoimax) \
    M(wcstok) M(wcstol) M(wcstold) M(wcstoll) M(wcstoul) M(wcstoull) \
    M(wcstoumax) M(wcswcs) M(wcswidth) M(wcsxfrm) M(__wcsxfrm_l) M(wcsxfrm_l) \
    M(wctob) M(wctrans) M(wctrans_l) M(wctype) M(__wctype_l) M(wctype_l) \
    M(wcwidth) M(wmemchr) M(wmemcmp) M(wmemcpy) M(wmemmove) M(wmemset) \
    M(wprintf) M(write) M(writev) M(wscanf) M(y0) M(y0f) \
    M(y1) M(y1f) M(yn) M(ynf) M(asctime) M(getopt_long) \
    M(getpwnam) M(getpwuid) M(localtime) M(mallinfo) M(mbrtowc) M(mbsnrtowcs) \
    M(mbsrtowcs) M(nftw) M(rand) M(strtok) M(system) M(unsetenv) \
    M(wcsnrtombs) \
    /**/
#define HOST_DATA(M) \
    M(daylight) M(_environ) M(environ) M(getdate_err) M(h_errno) M(in6addr_any) \
    M(in6addr_loopback) M(_ns_flagdata) M(opterr) M(optind) M(optopt) M(optreset) \
    M(program_invocation_name) M(program_invocation_short_name) M(signgam) M(timezone) M(tzname) \
    /**/
HOST_FUNCTIONS(DECLARE_HOST_FUNCTION)
#define DECLARE_HOST_DATA(name) extern "C" char host_data_##name __asm__(#name);
HOST_DATA(DECLARE_HOST_DATA)

extern "C" char host_data_stdin __asm__("stdin");
extern "C" char host_data_stdout __asm__("stdout");
extern "C" char host_data_stderr __asm__("stderr");
extern "C" char host_data_optarg __asm__("optarg");

namespace
{

/// Trace of the calls that the loaded code makes to the `dlopen` family, for the diagnostics.
bool trace = false;

std::recursive_mutex loader_mutex;
DynamicLoader * loader = nullptr;
std::unordered_map<std::string, void *> host_symbols;
thread_local std::string dl_error;
thread_local bool dl_error_pending = false;

/// The handle that stands for the host's C runtime (and for `dlopen(nullptr)`).
char host_handle_tag;
void * const host_handle = &host_handle_tag;

void setError(std::string message)
{
    if (trace)
        std::fprintf(stderr, "[loader] error: %s\n", message.c_str()); // NOLINT
    dl_error = std::move(message);
    dl_error_pending = true;
}

bool isGlibcLibrary(const char * name)
{
    const char * slash = std::strrchr(name, '/');
    std::string base = slash ? slash + 1 : name;
    for (const auto & library : glibc_libraries)
        if (base == library)
            return true;
    return false;
}

extern "C" void * shimDlopen(const char * name, int flags) noexcept
{
    if (trace)
        std::fprintf(stderr, "[loader] dlopen(%s, 0x%x)\n", name ? name : "NULL", static_cast<unsigned>(flags)); // NOLINT
    if (name == nullptr || isGlibcLibrary(name))
        return host_handle;
    try
    {
        std::lock_guard lock(loader_mutex);
        return loader->open(name);
    }
    catch (...)
    {
        setError(DB::getCurrentExceptionMessage(false));
        return nullptr;
    }
}

extern "C" void * shimDlmopen(long /*namespace*/, const char * name, int flags) noexcept
{
    return shimDlopen(name, flags);
}

extern "C" void * shimDlsym(void * handle, const char * name) noexcept
{
    void * result = nullptr;
    /// RTLD_DEFAULT is 0, RTLD_NEXT is -1.
    if (handle == host_handle || handle == nullptr || handle == reinterpret_cast<void *>(-1L))
    {
        if (auto it = host_symbols.find(name); it != host_symbols.end())
            result = it->second;
    }
    else
    {
        try
        {
            std::lock_guard lock(loader_mutex);
            result = loader->getSymbol(static_cast<LoadedLibrary *>(handle), name);
        }
        catch (...)
        {
            setError(DB::getCurrentExceptionMessage(false));
            return nullptr;
        }
    }
    if (trace)
        std::fprintf(stderr, "[loader] dlsym(%p, %s) = %p\n", handle, name, result); // NOLINT
    if (!result)
        setError(std::string("undefined symbol: ") + name);
    return result;
}

extern "C" void * shimDlvsym(void * handle, const char * name, const char * /*version*/) noexcept
{
    return shimDlsym(handle, name);
}

extern "C" int shimDlclose(void * handle) noexcept
{
    if (trace)
        std::fprintf(stderr, "[loader] dlclose(%p)\n", handle); // NOLINT
    /// Never unload: the driver keeps threads running in the code of the objects it opened.
    return 0;
}

extern "C" char * shimDlerror() noexcept
{
    if (!dl_error_pending)
        return nullptr;
    dl_error_pending = false;
    return dl_error.data();
}

/// glibc-only entry points, mapped to their musl counterparts.
extern "C" int shimXstat(int, const char * path, struct stat * buf) noexcept { return ::stat(path, buf); }
extern "C" int shimFxstat(int, int fd, struct stat * buf) noexcept { return ::fstat(fd, buf); }
extern "C" int shimLxstat(int, const char * path, struct stat * buf) noexcept { return ::lstat(path, buf); }
extern "C" int shimXmknod(int, const char * path, mode_t mode, dev_t * dev) noexcept { return ::mknod(path, mode, *dev); }

extern "C" int shimIsoc99Sscanf(const char * str, const char * format, ...) noexcept
{
    va_list args;
    va_start(args, format);
    int result = std::vsscanf(str, format, args);
    va_end(args);
    return result;
}

extern "C" int shimIsoc99Fscanf(FILE * file, const char * format, ...) noexcept
{
    va_list args;
    va_start(args, format);
    int result = std::vfscanf(file, format, args);
    va_end(args);
    return result;
}

extern "C" int shimIoPutc(int c, FILE * file) noexcept { return std::putc(c, file); }
extern "C" int shimIoGetc(FILE * file) noexcept { return std::getc(file); }
extern "C" const char * shimGnuGetLibcVersion() noexcept { return "2.35"; }

extern "C" int shimRegisterAtfork(void (*prepare)(), void (*parent)(), void (*child)(), void *) noexcept
{
    return ::pthread_atfork(prepare, parent, child);
}

/// The finalizers of the driver are never run, because it is never unloaded.
extern "C" void shimCxaFinalize(void *) noexcept {}

/// glibc exports the GNU variant under the name `strerror_r`: it returns the message.
extern "C" char * shimGnuStrerrorR(int error, char *, size_t) noexcept { return std::strerror(error); } // NOLINT(concurrency-mt-unsafe)

extern "C" ssize_t shimGetdelim(char ** line, size_t * size, int delimiter, FILE * file) noexcept
{
    return ::getdelim(line, size, delimiter, file);
}

extern "C" char * shimStrtokR(char * str, const char * delimiters, char ** save) noexcept
{
    return ::strtok_r(str, delimiters, save);
}

extern "C" FILE * shimFopen64(const char * path, const char * mode) noexcept { return std::fopen(path, mode); }

extern "C" int shimOpen64(const char * path, int flags, ...) noexcept
{
    mode_t mode = 0;
    if (flags & (O_CREAT | O_TMPFILE))
    {
        va_list args;
        va_start(args, flags);
        mode = va_arg(args, mode_t);
        va_end(args);
    }
    return ::open(path, flags, mode);
}

extern "C" void * shimMmap64(void * address, size_t length, int protection, int flags, int fd, off_t offset) noexcept
{
    return ::mmap(address, length, protection, flags, fd, offset);
}

extern "C" int shimFseeko64(FILE * file, off_t offset, int whence) noexcept { return ::fseeko(file, offset, whence); }
extern "C" off_t shimFtello64(FILE * file) noexcept { return ::ftello(file); }
extern "C" off_t shimLseek64(int fd, off_t offset, int whence) noexcept { return ::lseek(fd, offset, whence); }

extern "C" int shimAlphasort64(const struct dirent ** a, const struct dirent ** b) noexcept { return ::alphasort(a, b); }

extern "C" int shimScandir64(
    const char * path, struct dirent *** list, int (*filter)(const struct dirent *),
    int (*compare)(const struct dirent **, const struct dirent **)) noexcept
{
    return ::scandir(path, list, filter, compare);
}

/// The default thread stack of musl is too small for the driver: give the threads it creates 8 MiB.
extern "C" int shimPthreadCreate(pthread_t * thread, const pthread_attr_t * attributes, void * (*function)(void *), void * argument) noexcept
{
    if (attributes)
        return ::pthread_create(thread, attributes, function, argument);
    pthread_attr_t own_attributes;
    ::pthread_attr_init(&own_attributes);
    ::pthread_attr_setstacksize(&own_attributes, 8 << 20);
    int result = ::pthread_create(thread, &own_attributes, function, argument);
    ::pthread_attr_destroy(&own_attributes);
    return result;
}

void initializeHostSymbols()
{
#define REGISTER_HOST_FUNCTION(name) host_symbols[#name] = reinterpret_cast<void *>(&host_function_##name);
    HOST_FUNCTIONS(REGISTER_HOST_FUNCTION)
#undef REGISTER_HOST_FUNCTION

#define REGISTER_HOST_DATA(name) host_symbols[#name] = &host_data_##name;
    HOST_DATA(REGISTER_HOST_DATA)
#undef REGISTER_HOST_DATA

    host_symbols["stdin"] = &host_data_stdin;
    host_symbols["stdout"] = &host_data_stdout;
    host_symbols["stderr"] = &host_data_stderr;
    host_symbols["optarg"] = &host_data_optarg;

    auto shim = [](const char * name, auto * function) { host_symbols[name] = reinterpret_cast<void *>(function); };
    shim("dlopen", &shimDlopen);
    shim("dlmopen", &shimDlmopen);
    shim("dlsym", &shimDlsym);
    shim("dlvsym", &shimDlvsym);
    shim("dlclose", &shimDlclose);
    shim("dlerror", &shimDlerror);
    shim("__xstat", &shimXstat);
    shim("__xstat64", &shimXstat);
    shim("__fxstat", &shimFxstat);
    shim("__fxstat64", &shimFxstat);
    shim("__lxstat", &shimLxstat);
    shim("__lxstat64", &shimLxstat);
    shim("__xmknod", &shimXmknod);
    shim("__isoc99_sscanf", &shimIsoc99Sscanf);
    shim("__isoc99_fscanf", &shimIsoc99Fscanf);
    shim("_IO_putc", &shimIoPutc);
    shim("_IO_getc", &shimIoGetc);
    shim("gnu_get_libc_version", &shimGnuGetLibcVersion);
    shim("__register_atfork", &shimRegisterAtfork);
    shim("__cxa_finalize", &shimCxaFinalize);
    shim("strerror_r", &shimGnuStrerrorR);
    shim("__getdelim", &shimGetdelim);
    shim("__strtok_r", &shimStrtokR);
    shim("fopen64", &shimFopen64);
    shim("open64", &shimOpen64);
    shim("mmap64", &shimMmap64);
    shim("fseeko64", &shimFseeko64);
    shim("ftello64", &shimFtello64);
    shim("lseek64", &shimLseek64);
    shim("alphasort64", &shimAlphasort64);
    shim("scandir64", &shimScandir64);
    shim("pthread_create", &shimPthreadCreate);
}

/// A subset of the CUDA driver API, declared by hand to avoid a dependency on the CUDA headers.
using CUresult = int;
using CUdevice = int;
using CUcontext = void *;
using CUmodule = void *;
using CUfunction = void *;
using CUdeviceptr = unsigned long long;

constexpr CUresult CUDA_SUCCESS = 0;
constexpr CUresult CUDA_ERROR_NO_DEVICE = 100;

/// `data[i] = data[i] * 2 + 1`, compiled by `nvcc -ptx -arch=compute_75`.
const char * const kernel_ptx = R"PTX(
.version 7.0
.target sm_75
.address_size 64

.visible .entry add_one(
	.param .u64 add_one_param_0,
	.param .u32 add_one_param_1
)
{
	.reg .pred 	%p<2>;
	.reg .b32 	%r<9>;
	.reg .b64 	%rd<5>;

	ld.param.u64 	%rd1, [add_one_param_0];
	ld.param.u32 	%r2, [add_one_param_1];
	mov.u32 	%r3, %ctaid.x;
	mov.u32 	%r4, %ntid.x;
	mov.u32 	%r5, %tid.x;
	mad.lo.s32 	%r1, %r3, %r4, %r5;
	setp.ge.s32 	%p1, %r1, %r2;
	@%p1 bra 	$L__BB0_2;

	cvta.to.global.u64 	%rd2, %rd1;
	mul.wide.s32 	%rd3, %r1, 4;
	add.s64 	%rd4, %rd2, %rd3;
	ld.global.u32 	%r6, [%rd4];
	shl.b32 	%r7, %r6, 1;
	or.b32  	%r8, %r7, 1;
	st.global.u32 	[%rd4], %r8;

$L__BB0_2:
	ret;
}
)PTX";

struct Driver
{
    LoadedLibrary * library = nullptr;

    template <typename Function>
    Function get(const char * name)
    {
        auto * function = loader->getSymbol<Function>(library, name);
        if (!function)
            throw std::runtime_error(std::string("CUDA driver does not export ") + name);
        return function;
    }
};

/// Run the kernel on `count` integers with the image `image` (PTX text or a cubin) and check the result.
void runKernel(Driver & driver, const void * image, size_t count)
{
    auto cuGetErrorString = driver.get<CUresult (*)(CUresult, const char **)>("cuGetErrorString");
    auto check = [&](CUresult result, const char * what)
    {
        if (result != CUDA_SUCCESS)
        {
            const char * message = nullptr;
            cuGetErrorString(result, &message);
            FAIL() << what << " failed: " << result << " " << (message ? message : "");
        }
    };

    auto cuModuleLoadData = driver.get<CUresult (*)(CUmodule *, const void *)>("cuModuleLoadData");
    auto cuModuleGetFunction = driver.get<CUresult (*)(CUfunction *, CUmodule, const char *)>("cuModuleGetFunction");
    auto cuModuleUnload = driver.get<CUresult (*)(CUmodule)>("cuModuleUnload");
    auto cuMemAlloc = driver.get<CUresult (*)(CUdeviceptr *, size_t)>("cuMemAlloc_v2");
    auto cuMemFree = driver.get<CUresult (*)(CUdeviceptr)>("cuMemFree_v2");
    auto cuMemcpyHtoD = driver.get<CUresult (*)(CUdeviceptr, const void *, size_t)>("cuMemcpyHtoD_v2");
    auto cuMemcpyDtoH = driver.get<CUresult (*)(void *, CUdeviceptr, size_t)>("cuMemcpyDtoH_v2");
    auto cuLaunchKernel = driver.get<CUresult (*)(
        CUfunction, unsigned, unsigned, unsigned, unsigned, unsigned, unsigned, unsigned, void *, void **, void **)>(
        "cuLaunchKernel");
    auto cuCtxSynchronize = driver.get<CUresult (*)()>("cuCtxSynchronize");

    CUmodule module = nullptr;
    check(cuModuleLoadData(&module, image), "cuModuleLoadData");
    CUfunction function = nullptr;
    check(cuModuleGetFunction(&function, module, "add_one"), "cuModuleGetFunction");

    std::vector<int> host(count);
    for (size_t i = 0; i < count; ++i)
        host[i] = static_cast<int>(i);

    CUdeviceptr device = 0;
    check(cuMemAlloc(&device, count * sizeof(int)), "cuMemAlloc");
    check(cuMemcpyHtoD(device, host.data(), count * sizeof(int)), "cuMemcpyHtoD");

    int n = static_cast<int>(count);
    void * parameters[] = {&device, &n};
    unsigned block = 256;
    unsigned grid = static_cast<unsigned>((count + block - 1) / block);
    check(cuLaunchKernel(function, grid, 1, 1, block, 1, 1, 0, nullptr, parameters, nullptr), "cuLaunchKernel");
    check(cuCtxSynchronize(), "cuCtxSynchronize");

    check(cuMemcpyDtoH(host.data(), device, count * sizeof(int)), "cuMemcpyDtoH");
    check(cuMemFree(device), "cuMemFree");
    check(cuModuleUnload(module), "cuModuleUnload");

    for (size_t i = 0; i < count; ++i)
        ASSERT_EQ(host[i], static_cast<int>(i) * 2 + 1) << "at " << i;
}

}


TEST(DynamicLoaderCUDA, RunKernel)
{
    trace = clickhouseGetEnv("CUDA_LOADER_TRACE") != nullptr;
    initializeHostSymbols();

    DynamicLoader::Options options;
    options.provide_host_memory_functions = false;
    options.libraries_provided_by_host = glibc_libraries;
    /// Leaked on purpose: the driver starts threads that run its code until the process exits.
    loader = new DynamicLoader(options);
    /// `__tls_get_addr` is the loader's own: musl exports one for its own dynamic linker, which must not be used.
    host_symbols.erase("__tls_get_addr");
    for (const auto & [name, address] : host_symbols)
        loader->provideSymbol(name, address);

    Driver driver;
    try
    {
        driver.library = loader->open("libcuda.so.1");
    }
    catch (const DB::Exception & e)
    {
        if (std::string_view(e.message()).find("Cannot find shared library") != std::string_view::npos)
            GTEST_SKIP() << "no CUDA driver: " << e.message();
        throw;
    }

    auto cuInit = driver.get<CUresult (*)(unsigned)>("cuInit");
    auto cuDriverGetVersion = driver.get<CUresult (*)(int *)>("cuDriverGetVersion");
    auto cuDeviceGetCount = driver.get<CUresult (*)(int *)>("cuDeviceGetCount");
    auto cuDeviceGet = driver.get<CUresult (*)(CUdevice *, int)>("cuDeviceGet");
    auto cuDeviceGetName = driver.get<CUresult (*)(char *, int, CUdevice)>("cuDeviceGetName");
    auto cuDevicePrimaryCtxRetain = driver.get<CUresult (*)(CUcontext *, CUdevice)>("cuDevicePrimaryCtxRetain");
    auto cuDevicePrimaryCtxRelease = driver.get<CUresult (*)(CUdevice)>("cuDevicePrimaryCtxRelease_v2");
    auto cuCtxSetCurrent = driver.get<CUresult (*)(CUcontext)>("cuCtxSetCurrent");

    CUresult init_result = cuInit(0);
    if (init_result == CUDA_ERROR_NO_DEVICE)
        GTEST_SKIP() << "no CUDA device";
    ASSERT_EQ(init_result, CUDA_SUCCESS);

    int version = 0;
    ASSERT_EQ(cuDriverGetVersion(&version), CUDA_SUCCESS);
    int device_count = 0;
    ASSERT_EQ(cuDeviceGetCount(&device_count), CUDA_SUCCESS);
    ASSERT_GT(device_count, 0);

    CUdevice device = 0;
    ASSERT_EQ(cuDeviceGet(&device, 0), CUDA_SUCCESS);
    char name[256] = {};
    ASSERT_EQ(cuDeviceGetName(name, sizeof(name), device), CUDA_SUCCESS);
    std::cerr << "CUDA driver version " << version << ", " << device_count << " device(s), device 0: " << name << "\n";

    CUcontext context = nullptr;
    ASSERT_EQ(cuDevicePrimaryCtxRetain(&context, device), CUDA_SUCCESS);
    ASSERT_EQ(cuCtxSetCurrent(context), CUDA_SUCCESS);

    /// PTX goes through the JIT compiler, which the driver loads with `dlopen`.
    runKernel(driver, kernel_ptx, 1000000);

    /// Optionally, a native cubin for this device.
    if (const char * cubin_path = clickhouseGetEnv("CUDA_LOADER_TEST_CUBIN"))
    {
        std::ifstream file(cubin_path, std::ios::binary);
        std::stringstream contents;
        contents << file.rdbuf();
        std::string cubin = contents.str();
        ASSERT_FALSE(cubin.empty());
        runKernel(driver, cubin.data(), 1000000);
    }

    /// The driver API from several threads at once: each thread uses the context and launches its own kernels.
    std::vector<std::thread> threads;
    std::atomic<int> failures = 0;
    for (int t = 0; t < 8; ++t)
        threads.emplace_back([&]
        {
            if (cuCtxSetCurrent(context) != CUDA_SUCCESS)
                ++failures;
            for (int i = 0; i < 20; ++i)
                runKernel(driver, kernel_ptx, 100000);
        });
    for (auto & thread : threads)
        thread.join();
    ASSERT_EQ(failures, 0);

    ASSERT_EQ(cuCtxSetCurrent(nullptr), CUDA_SUCCESS);
    ASSERT_EQ(cuDevicePrimaryCtxRelease(device), CUDA_SUCCESS);
}

#endif
