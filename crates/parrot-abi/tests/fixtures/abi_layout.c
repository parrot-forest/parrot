// SPDX-License-Identifier: AGPL-3.0-only
// Independent C11 consumer of the v1 metadata and extension tables.
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

typedef struct { const uint8_t *ptr; uint32_t len; } AbiStr;
typedef struct {
    const uint8_t *type_key;
    uint32_t key_len;
    const uint8_t *payload;
    uint32_t payload_len;
} AbiMsg;
typedef struct {
    uint8_t *buf;
#ifdef REVERSED_REPLY
    uint32_t written, cap;
#else
    uint32_t cap, written;
#endif
} AbiReplyBuf;
typedef struct {
    uint32_t (*handle_msg)(void *, AbiMsg, AbiReplyBuf *);
    uint32_t (*on_drain)(void *);
} AbiVt;
typedef struct { const AbiVt *vt; void *self_; } AbiComponent;
typedef struct {
    uint32_t (*construct)(AbiStr, AbiComponent **);
    void (*destroy)(AbiComponent *);
} AbiHooks;
typedef struct {
    uint32_t abi_version, parrot_min;
    const uint8_t *name;
    uint32_t name_len;
    AbiHooks hooks;
} AbiMeta;

typedef struct { uint8_t trace_id[16], span_id[8]; } AbiTraceParentV1;
typedef struct { uint64_t handle; AbiTraceParentV1 parent; } AbiSpanV1;
typedef struct {
    void *context;
    uint32_t (*start)(void *, uint64_t, AbiStr, AbiSpanV1 *);
    uint32_t (*finish)(void *, uint64_t, uint32_t);
} AbiRecordingHostV1;
typedef struct {
    void *context;
    uint32_t (*ask)(void *, AbiStr, AbiMsg, AbiStr, AbiReplyBuf *, uint32_t);
    uint32_t (*tell)(void *, AbiStr, AbiMsg, uint32_t);
} AbiMessagingHostV1;
typedef struct {
    void *context;
    uint32_t (*register_service)(void *, AbiStr, uint32_t);
    uint32_t (*deregister)(void *, AbiStr, uint32_t);
    uint32_t (*subscribe)(void *, AbiStr, uint32_t, uint64_t *);
    uint32_t (*next)(void *, uint64_t, uint32_t, AbiReplyBuf *, uint32_t *);
    uint32_t (*close)(void *, uint64_t);
} AbiServicesHostV1;

#define TRACE_ARGS void *, AbiMsg, AbiReplyBuf *, const AbiTraceParentV1 *
#define RECORD_ARGS TRACE_ARGS, const AbiRecordingHostV1 *
#define MESSAGE_ARGS RECORD_ARGS, const AbiMessagingHostV1 *
typedef struct { uint32_t (*handle_msg)(TRACE_ARGS); } AbiTraceV1;
typedef struct { uint32_t (*handle_msg)(RECORD_ARGS); } AbiRecordingV1;
typedef struct { uint32_t (*handle_msg)(MESSAGE_ARGS); } AbiMessagingV1;
typedef struct {
    uint32_t (*handle_msg)(MESSAGE_ARGS, const AbiServicesHostV1 *);
} AbiServicesV1;
typedef struct {
    uint32_t (*construct)(AbiStr, AbiComponent **, const AbiTraceParentV1 *, const AbiRecordingHostV1 *);
    uint32_t (*on_drain)(void *, const AbiTraceParentV1 *, const AbiRecordingHostV1 *);
    uint32_t (*destroy)(AbiComponent *, const AbiTraceParentV1 *, const AbiRecordingHostV1 *);
} AbiLifecycleV1;

#define TYPE(T) printf(#T " %zu %zu", sizeof(T), _Alignof(T))
#define FIELD(T, F) printf(" %zu", offsetof(T, F))
int main(void) {
    TYPE(AbiStr);
    FIELD(AbiStr, ptr);
    FIELD(AbiStr, len);
    putchar('\n');
    TYPE(AbiMsg);
    FIELD(AbiMsg, type_key);
    FIELD(AbiMsg, key_len);
    FIELD(AbiMsg, payload);
    FIELD(AbiMsg, payload_len);
    putchar('\n');
    TYPE(AbiReplyBuf);
    FIELD(AbiReplyBuf, buf);
    FIELD(AbiReplyBuf, cap);
    FIELD(AbiReplyBuf, written);
    putchar('\n');
    TYPE(AbiVt);
    FIELD(AbiVt, handle_msg);
    FIELD(AbiVt, on_drain);
    putchar('\n');
    TYPE(AbiTraceParentV1);
    FIELD(AbiTraceParentV1, trace_id);
    FIELD(AbiTraceParentV1, span_id);
    putchar('\n');
    TYPE(AbiTraceV1);
    FIELD(AbiTraceV1, handle_msg);
    putchar('\n');
    TYPE(AbiLifecycleV1);
    FIELD(AbiLifecycleV1, construct);
    FIELD(AbiLifecycleV1, on_drain);
    FIELD(AbiLifecycleV1, destroy);
    putchar('\n');
    TYPE(AbiSpanV1);
    FIELD(AbiSpanV1, handle);
    FIELD(AbiSpanV1, parent);
    putchar('\n');
    TYPE(AbiRecordingHostV1);
    FIELD(AbiRecordingHostV1, context);
    FIELD(AbiRecordingHostV1, start);
    FIELD(AbiRecordingHostV1, finish);
    putchar('\n');
    TYPE(AbiRecordingV1);
    FIELD(AbiRecordingV1, handle_msg);
    putchar('\n');
    TYPE(AbiMessagingHostV1);
    FIELD(AbiMessagingHostV1, context);
    FIELD(AbiMessagingHostV1, ask);
    FIELD(AbiMessagingHostV1, tell);
    putchar('\n');
    TYPE(AbiMessagingV1);
    FIELD(AbiMessagingV1, handle_msg);
    putchar('\n');
    TYPE(AbiServicesHostV1);
    FIELD(AbiServicesHostV1, context);
    FIELD(AbiServicesHostV1, register_service);
    FIELD(AbiServicesHostV1, deregister);
    FIELD(AbiServicesHostV1, subscribe);
    FIELD(AbiServicesHostV1, next);
    FIELD(AbiServicesHostV1, close);
    putchar('\n');
    TYPE(AbiServicesV1);
    FIELD(AbiServicesV1, handle_msg);
    putchar('\n');
    TYPE(AbiComponent);
    FIELD(AbiComponent, vt);
    FIELD(AbiComponent, self_);
    putchar('\n');
    TYPE(AbiHooks);
    FIELD(AbiHooks, construct);
    FIELD(AbiHooks, destroy);
    putchar('\n');
    TYPE(AbiMeta);
    FIELD(AbiMeta, abi_version);
    FIELD(AbiMeta, parrot_min);
    FIELD(AbiMeta, name);
    FIELD(AbiMeta, name_len);
    FIELD(AbiMeta, hooks);
    putchar('\n');
    return 0;
}
