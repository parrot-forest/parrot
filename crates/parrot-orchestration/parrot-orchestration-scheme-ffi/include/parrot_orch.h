#ifndef PARROT_ORCH_H
#define PARROT_ORCH_H
#include <stdint.h>
#include <stddef.h>
#ifdef __cplusplus
extern "C" {
#endif

#define PARROT_ORCH_ABI 2u
typedef struct parrot_orch_host parrot_orch_host_t;
typedef struct parrot_orch_run parrot_orch_run_t;
enum {
    ORCH_OK = 0, ORCH_PENDING = 1, ORCH_INVALID = -1, ORCH_VERSION = -2,
    ORCH_HANDLE = -3, ORCH_STATE = -4, ORCH_CANCELLED = -5,
    ORCH_DEADLINE = -6, ORCH_UNKNOWN = -7, ORCH_FAILED = -8,
    ORCH_CALLBACK = -9, ORCH_LIMIT = -10, ORCH_INTERNAL = -11
};
enum { ORCH_CALL = 1, ORCH_RESULT = 2, ORCH_EVENT = 3 };

/* Callbacks execute on the start/observe caller. Bytes are borrowed for the
 * call only. Return promptly and never unwind across the C boundary.
 * CALL: token identifies one read-only ffi.lookup/v1 request. Return OK to
 * echo its datum, PENDING to complete via run_complete, or a negative code
 * to reject it. RESULT: canonical output. EVENT: UTF-8 lifecycle event name.
 * RESULT and EVENT use one-based sequence numbers and require OK. */
typedef int32_t (*parrot_orch_callback_t)(void *user, int32_t kind, uint64_t token,
                                         const uint8_t *bytes, size_t len);
uint32_t parrot_orch_abi_version(void);
/* Trusted configuration datum (2 "tenant" timeout_ms #t "source").
 * #t grants ffi.lookup/v1 only. #f grants no operations. */
int32_t parrot_orch_host_create(const uint8_t *, size_t, parrot_orch_host_t **);
/* Run datum (2 input). No program, tenant or grants can be passed here. */
int32_t parrot_orch_run_create(parrot_orch_host_t *, const uint8_t *, size_t,
                               parrot_orch_run_t **);
/* Blocks until terminal, including pending callbacks. Use a native thread
 * outside Tokio. The library never retains user data after return. */
int32_t parrot_orch_run_start(parrot_orch_run_t *, parrot_orch_callback_t, void *);
int32_t parrot_orch_run_complete(parrot_orch_run_t *, uint64_t, const uint8_t *, size_t);
/* Cancellation is cooperative. Reason may be NULL with zero length. */
int32_t parrot_orch_run_cancel(parrot_orch_run_t *, const uint8_t *, size_t);
/* Read the finished run's checkpoint events and result after sequence N.
 * Observation never reissues a CALL. */
int32_t parrot_orch_run_observe(parrot_orch_run_t *, uint64_t, parrot_orch_callback_t, void *);
/* Last status on this thread. Owned UTF-8 bytes, no trailing NUL.
 * Return the exact pair once to buffer_free. */
int32_t parrot_orch_last_error(uint8_t **, size_t *);
void parrot_orch_buffer_free(uint8_t *, size_t);
/* Handles are opaque process-local identifiers. Closing a host revokes all
 * its runs. Free cancels in-flight work but does not join the caller thread.
 * Join start/observe before disposing user data. Keep the library loaded. */
void parrot_orch_run_free(parrot_orch_run_t *);
void parrot_orch_host_free(parrot_orch_host_t *);
#ifdef __cplusplus
}
#endif
#endif
