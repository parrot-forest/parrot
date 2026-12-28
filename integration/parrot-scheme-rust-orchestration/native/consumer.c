#include "parrot_orch.h"
#include <assert.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>

#define BYTES(s) (const uint8_t *)(s), strlen(s)
#define LOOKUP "(import (rnrs) (parrot actor) (parrot component)) (+ 1/3 (component-call \\\"ffi.lookup/v1\\\" (request)))"
#define CONFIG "(2 \"tenant-a\" 5000 #t \"" LOOKUP "\")"
typedef struct {
    parrot_orch_run_t *run, *other;
    uint64_t token, sequence;
    int calls, events, results;
    enum { ECHO, ASYNC, CANCEL, FREE, EXPIRE, REJECT } mode;
    pthread_t worker;
} fixture;

static parrot_orch_host_t *open_host(const char *config) {
    parrot_orch_host_t *host = NULL;
    assert(parrot_orch_host_create(BYTES(config), &host) == ORCH_OK && host);
    return host;
}

static parrot_orch_run_t *create(parrot_orch_host_t *host) {
    parrot_orch_run_t *run = NULL;
    assert(parrot_orch_run_create(host, BYTES("(2 1/3)"), &run) == ORCH_OK && run);
    return run;
}

static void *resume(void *arg) {
    fixture *f = arg;
    if (f->mode == FREE) {
        parrot_orch_run_free(f->run);
    } else if (f->mode == CANCEL) {
        assert(parrot_orch_run_cancel(f->run, NULL, 0) == ORCH_OK);
    } else {
        assert(parrot_orch_run_complete(f->other, f->token, BYTES("1/3")) == ORCH_STATE);
        assert(parrot_orch_run_complete(f->run, f->token + 1, BYTES("1/3")) == ORCH_STATE);
        assert(parrot_orch_run_complete(f->run, f->token, BYTES("not valid")) == ORCH_INVALID);
        assert(parrot_orch_run_complete(f->run, f->token, BYTES("1/3")) == ORCH_OK);
        assert(parrot_orch_run_complete(f->run, f->token, BYTES("1/3")) == ORCH_STATE);
    }
    return NULL;
}

static int32_t reply(void *arg, int32_t kind, uint64_t id, const uint8_t *p, size_t n) {
    fixture *f = arg;
    if (kind == ORCH_CALL) {
        assert(n == 3 && !memcmp(p, "1/3", 3));
        assert(++f->calls == 1);
        f->token = id;
        if (f->mode == ECHO) return ORCH_OK;
        if (f->mode == REJECT) return ORCH_FAILED;
        if (f->mode != EXPIRE) assert(!pthread_create(&f->worker, NULL, resume, f));
        return ORCH_PENDING;
    }
    assert(id > f->sequence);
    f->sequence = id;
    if (kind == ORCH_EVENT) {
        assert(n > 0);
        f->events++;
    } else {
        assert(kind == ORCH_RESULT && n == 3 && !memcmp(p, "2/3", 3));
        f->results++;
    }
    return ORCH_OK;
}

int main(void) {
    assert(parrot_orch_abi_version() == PARROT_ORCH_ABI);
    parrot_orch_host_t *host = NULL;
    assert(parrot_orch_host_create(BYTES("(1)"), &host) == ORCH_VERSION && !host);
    uint8_t *msg = NULL;
    size_t len = 0;
    assert(parrot_orch_last_error(&msg, &len) == ORCH_OK && len == strlen("unsupported orchestration ABI version"));
    parrot_orch_buffer_free(msg, len);
    assert(parrot_orch_host_create(NULL, 1, &host) == ORCH_INVALID);
    assert(parrot_orch_host_create(BYTES("(2 \"\" 123 #f \"1\")"), &host) == ORCH_INVALID);
    host = open_host(CONFIG);
    parrot_orch_run_t *bad = NULL;
    assert(parrot_orch_run_create(host, BYTES("(3 1)"), &bad) == ORCH_VERSION && !bad);
    assert(parrot_orch_run_create(host, BYTES("(2 1 \"inject\")"), &bad) == ORCH_INVALID);
    assert(parrot_orch_run_create(host, (const uint8_t *)"1", SIZE_MAX, &bad) == ORCH_INVALID);
    assert(parrot_orch_run_create(host, BYTES("(2 1)"), NULL) == ORCH_INVALID);
    assert(parrot_orch_run_cancel((parrot_orch_run_t *)host, NULL, 0) == ORCH_HANDLE);
    parrot_orch_host_t *other = open_host(CONFIG);
    parrot_orch_run_t *idle = create(other);
    assert(parrot_orch_run_observe(idle, 0, reply, NULL) == ORCH_STATE);
    assert(parrot_orch_run_start(idle, NULL, NULL) == ORCH_INVALID);
    for (int mode = ECHO; mode <= REJECT; mode++) {
        if (mode == EXPIRE) continue;
        fixture f = {.run = create(host), .other = idle, .mode = mode};
        int32_t rc = parrot_orch_run_start(f.run, reply, &f);
        assert(f.calls == 1);
        if (mode == ASYNC || mode == CANCEL || mode == FREE) assert(!pthread_join(f.worker, NULL));
        if (mode == CANCEL || mode == FREE) {
            assert((rc == ORCH_CANCELLED || rc == ORCH_UNKNOWN) && f.results == 0);
        } else if (mode == REJECT) {
            assert(rc == ORCH_CALLBACK && f.results == 0);
        } else {
            assert(rc == ORCH_OK && f.results == 1);
            assert(parrot_orch_run_start(f.run, reply, &f) == ORCH_STATE);
            fixture observer = {0};
            assert(parrot_orch_run_observe(f.run, 0, reply, &observer) == ORCH_OK);
            assert(observer.events >= 3 && observer.results == 1 && !observer.calls);
            assert(observer.sequence == f.sequence);
            assert(parrot_orch_run_observe(f.run, observer.sequence, reply, &observer) == ORCH_OK);
            assert(observer.results == 1);
        }
        parrot_orch_run_free(f.run);
        parrot_orch_run_free(f.run);
        assert(parrot_orch_run_start(f.run, reply, &f) == ORCH_HANDLE);
    }
    parrot_orch_host_free(host);
    parrot_orch_host_free(host);
    assert(parrot_orch_run_cancel(idle, BYTES("stop")) == ORCH_OK);
    assert(parrot_orch_run_start(idle, reply, NULL) == ORCH_CANCELLED);
    parrot_orch_host_free(other);
    assert(parrot_orch_run_cancel(idle, NULL, 0) == ORCH_HANDLE);
    host = open_host("(2 \"tenant-b\" 5000 #f \"" LOOKUP "\")");
    fixture denied = {.run = create(host)};
    assert(parrot_orch_run_start(denied.run, reply, &denied) == ORCH_FAILED);
    assert(!denied.calls && !denied.results);
    parrot_orch_host_free(host);
    host = open_host("(2 \"tenant-b\" 250 #t \"" LOOKUP "\")");
    fixture expired = {.run = create(host), .mode = EXPIRE};
    int32_t rc = parrot_orch_run_start(expired.run, reply, &expired);
    assert((rc == ORCH_DEADLINE || rc == ORCH_UNKNOWN) && !expired.results && expired.calls == 1);
    assert(parrot_orch_run_complete(expired.run, expired.token, BYTES("1/3")) == ORCH_STATE);
    parrot_orch_host_free(host);
    puts("native Scheme ABI v2 passed: exact datum, callbacks, cancellation, deadline, replay, ownership");
    return 0;
}
