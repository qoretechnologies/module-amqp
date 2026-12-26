/* Copyright (C) 2026 Qore Technologies, s.r.o.
   SPDX-License-Identifier: MIT

   A stand-in for the host name lookup, preloaded by ConnectionAddresses.qtest.
   AMQP_TEST_ANSWERS=<name>=<answer>[|<answer>...][;<name>=...]: the first lookup of a name gives the first answer, each
   later one the next, and the last one is repeated.  An answer is a list of addresses separated by commas; "-" is a
   lookup that fails, "~" an IPv6 address with a scope.  Each lookup of these names adds a line to
   AMQP_TEST_LOOKUPS.  */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <netdb.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

typedef int (*lookup_t)(const char*, const char*, const struct addrinfo*, struct addrinfo**);
typedef int (*close_t)(int);

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static int counts[32];

int close(int fd) {
    close_t next_close = (close_t)dlsym(RTLD_NEXT, "close");
    const char* rst_env = getenv("AMQP_TEST_RST_PORT");
    if (rst_env && *rst_env) {
        int rst_port = atoi(rst_env);
        if (rst_port > 0) {
            struct sockaddr_storage local_addr, peer_addr;
            socklen_t local_len = sizeof(local_addr);
            socklen_t peer_len = sizeof(peer_addr);
            if (getsockname(fd, (struct sockaddr*)&local_addr, &local_len) == 0
                    && getpeername(fd, (struct sockaddr*)&peer_addr, &peer_len) == 0) {
                int local_port = 0;
                if (local_addr.ss_family == AF_INET) {
                    local_port = ntohs(((struct sockaddr_in*)&local_addr)->sin_port);
                } else if (local_addr.ss_family == AF_INET6) {
                    local_port = ntohs(((struct sockaddr_in6*)&local_addr)->sin6_port);
                }
                if (local_port == rst_port) {
                    struct linger lg = {1, 0};
                    setsockopt(fd, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
                }
            }
        }
    }
    return next_close(fd);
}

int getaddrinfo(const char* host, const char* service, const struct addrinfo* hints, struct addrinfo** result) {
    lookup_t next = (lookup_t)dlsym(RTLD_NEXT, "getaddrinfo");
    const char* env = getenv("AMQP_TEST_ANSWERS");
    if (!host || !env) {
        return next(host, service, hints, result);
    }
    char* all = strdup(env);
    char* s1;
    int i = 0;
    for (char* entry = strtok_r(all, ";", &s1); entry && i < 32; entry = strtok_r(NULL, ";", &s1), ++i) {
        char* answers = strchr(entry, '=');
        *answers++ = 0;
        if (strcmp(entry, host)) {
            continue;
        }
        pthread_mutex_lock(&lock);
        int n = counts[i]++;
        FILE* f = fopen(getenv("AMQP_TEST_LOOKUPS"), "a");
        if (f) {
            fprintf(f, "%s\n", host);
            fclose(f);
        }
        pthread_mutex_unlock(&lock);
        if (n > 0) {
            const char* delay_env = getenv("AMQP_TEST_RECONNECT_DELAY_MS");
            if (delay_env && *delay_env) {
                int delay_ms = atoi(delay_env);
                if (delay_ms > 0) {
                    usleep((useconds_t)delay_ms * 1000);
                }
            }
        }
        char* s2;
        char* answer = strtok_r(answers, "|", &s2);
        for (char* a; n > 0 && (a = strtok_r(NULL, "|", &s2)); --n) {
            answer = a;
        }
        struct addrinfo* first = NULL;
        struct addrinfo** tail = &first;
        int rc = 0;
        char* s3;
        for (char* a = strtok_r(answer, ",", &s3); a && !rc; a = strtok_r(NULL, ",", &s3)) {
            if (!strcmp(a, "-")) {
                rc = EAI_AGAIN;
                break;
            }
            rc = next(strcmp(a, "~") ? a : "fe80::1", service, hints, tail);
            if (!rc && !strcmp(a, "~")) {
                ((struct sockaddr_in6*)(*tail)->ai_addr)->sin6_scope_id = 1;
            }
            while (*tail) {
                tail = &(*tail)->ai_next;
            }
        }
        free(all);
        if (rc) {
            if (first) {
                freeaddrinfo(first);
            }
            return rc;
        }
        *result = first;
        return 0;
    }
    free(all);
    return next(host, service, hints, result);
}
