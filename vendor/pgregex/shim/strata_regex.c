/*
 * strata: the regex library's entry points as strata calls them (regex.rs): a compiled
 * expression on the C heap, Postgres's message for a failure, and the stack check its
 * recursion makes.
 *
 * stack_is_too_deep: Postgres refuses ("regular expression is too complex") past
 * max_stack_depth, 2MB by default, from where the backend started; strata measures from where
 * the call into the library started, and also refuses within a margin of the thread's own end,
 * so that a thread with a smaller stack is refused rather than overflowed.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "postgres.h"
#include "mb/pg_wchar.h"
#include "regex/regex.h"

#include <pthread.h>

#define STRATA_MAX_STACK_DEPTH (2 * 1024 * 1024)
#define STRATA_STACK_MARGIN (128 * 1024)

static __thread char *stack_entry;
static __thread char *stack_low;

static void
enter(void)
{
	char		here;
	pthread_t	self = pthread_self();

	stack_entry = &here;
	if (stack_low == NULL)
	{
#ifdef __APPLE__
		char	   *top = (char *) pthread_get_stackaddr_np(self);

		stack_low = top - pthread_get_stacksize_np(self);
#else
		pthread_attr_t attr;
		void	   *addr;
		size_t		size;

		if (pthread_getattr_np(self, &attr) == 0)
		{
			if (pthread_attr_getstack(&attr, &addr, &size) == 0)
				stack_low = (char *) addr;
			pthread_attr_destroy(&attr);
		}
#endif
	}
}

bool
stack_is_too_deep(void)
{
	char		here;

	if (stack_entry != NULL && stack_entry - &here > STRATA_MAX_STACK_DEPTH)
		return true;
	if (stack_low != NULL && &here - stack_low < STRATA_STACK_MARGIN)
		return true;
	return false;
}

/*
 * Compile `len` characters of `pattern`: REG_OKAY and the expression in *out, its number of
 * parenthesized subexpressions in *nsub; or the error code, with its message in errbuf.
 */
int
strata_regcomp(regex_t **out, size_t *nsub, const pg_wchar *pattern, size_t len,
			   int cflags, char *errbuf, size_t errlen)
{
	regex_t    *re = (regex_t *) malloc(sizeof(regex_t));
	int			rc;

	if (re == NULL)
		rc = REG_ESPACE;
	else
	{
		enter();
		/* 100, DEFAULT_COLLATION_OID: the collation is the one strata has. */
		rc = pg_regcomp(re, pattern, len, cflags, 100);
	}
	if (rc != REG_OKAY)
	{
		pg_regerror(rc, re, errbuf, errlen);
		free(re);
		return rc;
	}
	*out = re;
	*nsub = re->re_nsub;
	return REG_OKAY;
}

/*
 * pg_regexec from character `start` of `len`: REG_OKAY with the match in pmatch, REG_NOMATCH,
 * or an error code with its message in errbuf.
 */
int
strata_regexec(regex_t *re, const pg_wchar *data, size_t len, size_t start, size_t nmatch,
			   regmatch_t *pmatch, char *errbuf, size_t errlen)
{
	int			rc;

	enter();
	rc = pg_regexec(re, data, len, start, NULL, nmatch, pmatch, 0);
	if (rc != REG_OKAY && rc != REG_NOMATCH)
		pg_regerror(rc, re, errbuf, errlen);
	return rc;
}

void
strata_regfree(regex_t *re)
{
	pg_regfree(re);
	free(re);
}
