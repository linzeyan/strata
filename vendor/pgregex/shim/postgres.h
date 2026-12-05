/*
 * strata: what the PostgreSQL regex library (src/, include/regex/, unmodified from
 * PostgreSQL 17.8) reads of postgres.h, for building it outside the server. Memory is the C
 * allocator's: regfree releases all of a compiled expression, and a failed compile leaves
 * nothing allocated, so no memory context is needed. There is no query cancel to check.
 */
#ifndef STRATA_POSTGRES_H
#define STRATA_POSTGRES_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef unsigned int Oid;
typedef struct varlena text;

#define palloc_extended(n, flags) malloc(n)
#define repalloc_extended(p, n, flags) realloc((p), (n))
#define pfree(p) free(p)
#define MCXT_ALLOC_NO_OOM 0
#define CHECK_FOR_INTERRUPTS() ((void) 0)
#define Assert(x) ((void) 0)
#define lengthof(array) (sizeof(array) / sizeof((array)[0]))
#define likely(x) __builtin_expect((x) != 0, 1)
#define unlikely(x) __builtin_expect((x) != 0, 0)
#define FLEXIBLE_ARRAY_MEMBER

#endif
