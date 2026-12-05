/*
 * strata: in place of PostgreSQL's regc_pg_locale.c, which regcomp.c #includes. Postgres asks
 * the collation's locale what each character is; strata has the one behaviour of a UTF-8 libc
 * locale (PG_REGEX_LOCALE_WIDE_L, a database made with en_US.utf8), its classes answered from
 * Unicode's properties by strata (regex.rs, strata_regex_ctype). The cache of a class's
 * characters is shared by every thread, hence its lock; its entries are never freed, as
 * Postgres's are not, so a cvec handed out stays valid.
 */
#include <pthread.h>

enum strata_ctype
{
	STRATA_DIGIT,
	STRATA_ALPHA,
	STRATA_ALNUM,
	STRATA_UPPER,
	STRATA_LOWER,
	STRATA_GRAPH,
	STRATA_PRINT,
	STRATA_PUNCT,
	STRATA_SPACE,
};

extern int	strata_regex_ctype(pg_wchar c, int ctype);
extern pg_wchar strata_regex_case(pg_wchar c, int upper);

void
pg_set_regex_collation(Oid collation)
{
	(void) collation;
}

static int
pg_wc_isdigit(pg_wchar c)
{
	return strata_regex_ctype(c, STRATA_DIGIT);
}

static int
pg_wc_isalpha(pg_wchar c)
{
	return strata_regex_ctype(c, STRATA_ALPHA);
}

static int
pg_wc_isalnum(pg_wchar c)
{
	return strata_regex_ctype(c, STRATA_ALNUM);
}

static int
pg_wc_isword(pg_wchar c)
{
	/* We define word characters as alnum class plus underscore */
	if (c == CHR('_'))
		return 1;
	return pg_wc_isalnum(c);
}

static int
pg_wc_isupper(pg_wchar c)
{
	return strata_regex_ctype(c, STRATA_UPPER);
}

static int
pg_wc_islower(pg_wchar c)
{
	return strata_regex_ctype(c, STRATA_LOWER);
}

static int
pg_wc_isgraph(pg_wchar c)
{
	return strata_regex_ctype(c, STRATA_GRAPH);
}

static int
pg_wc_isprint(pg_wchar c)
{
	return strata_regex_ctype(c, STRATA_PRINT);
}

static int
pg_wc_ispunct(pg_wchar c)
{
	return strata_regex_ctype(c, STRATA_PUNCT);
}

static int
pg_wc_isspace(pg_wchar c)
{
	return strata_regex_ctype(c, STRATA_SPACE);
}

static pg_wchar
pg_wc_toupper(pg_wchar c)
{
	return strata_regex_case(c, 1);
}

static pg_wchar
pg_wc_tolower(pg_wchar c)
{
	return strata_regex_case(c, 0);
}

typedef int (*pg_wc_probefunc) (pg_wchar c);

typedef struct pg_ctype_cache
{
	pg_wc_probefunc probefunc;	/* pg_wc_isalpha or a sibling */
	struct cvec cv;				/* cache entry contents */
	struct pg_ctype_cache *next;	/* chain link */
} pg_ctype_cache;

static pg_ctype_cache *pg_ctype_cache_list = NULL;
static pthread_mutex_t pg_ctype_cache_lock = PTHREAD_MUTEX_INITIALIZER;

/*
 * Add a chr or range to pcc->cv; return false if run out of memory
 */
static bool
store_match(pg_ctype_cache *pcc, pg_wchar chr1, int nchrs)
{
	chr		   *newchrs;

	if (nchrs > 1)
	{
		if (pcc->cv.nranges >= pcc->cv.rangespace)
		{
			pcc->cv.rangespace *= 2;
			newchrs = (chr *) realloc(pcc->cv.ranges,
									  pcc->cv.rangespace * sizeof(chr) * 2);
			if (newchrs == NULL)
				return false;
			pcc->cv.ranges = newchrs;
		}
		pcc->cv.ranges[pcc->cv.nranges * 2] = chr1;
		pcc->cv.ranges[pcc->cv.nranges * 2 + 1] = chr1 + nchrs - 1;
		pcc->cv.nranges++;
	}
	else
	{
		if (pcc->cv.nchrs >= pcc->cv.chrspace)
		{
			pcc->cv.chrspace *= 2;
			newchrs = (chr *) realloc(pcc->cv.chrs,
									  pcc->cv.chrspace * sizeof(chr));
			if (newchrs == NULL)
				return false;
			pcc->cv.chrs = newchrs;
		}
		pcc->cv.chrs[pcc->cv.nchrs++] = chr1;
	}
	return true;
}

/*
 * The characters up to MAX_SIMPLE_CHR the probe function takes, as Postgres's
 * pg_ctype_get_cache finds them; those above are asked at run time
 * (cclasscode). NULL if out of memory.
 */
static struct cvec *
pg_ctype_get_cache(pg_wc_probefunc probefunc, int cclasscode)
{
	pg_ctype_cache *pcc;
	pg_wchar	cur_chr;
	int			nmatches;

	pthread_mutex_lock(&pg_ctype_cache_lock);
	for (pcc = pg_ctype_cache_list; pcc != NULL; pcc = pcc->next)
	{
		if (pcc->probefunc == probefunc)
		{
			pthread_mutex_unlock(&pg_ctype_cache_lock);
			return &pcc->cv;
		}
	}

	pcc = (pg_ctype_cache *) malloc(sizeof(pg_ctype_cache));
	if (pcc == NULL)
	{
		pthread_mutex_unlock(&pg_ctype_cache_lock);
		return NULL;
	}
	pcc->probefunc = probefunc;
	pcc->cv.nchrs = 0;
	pcc->cv.chrspace = 128;
	pcc->cv.chrs = (chr *) malloc(pcc->cv.chrspace * sizeof(chr));
	pcc->cv.nranges = 0;
	pcc->cv.rangespace = 64;
	pcc->cv.ranges = (chr *) malloc(pcc->cv.rangespace * sizeof(chr) * 2);
	if (pcc->cv.chrs == NULL || pcc->cv.ranges == NULL)
		goto out_of_memory;
	pcc->cv.cclasscode = cclasscode;

	nmatches = 0;				/* number of consecutive matches */
	for (cur_chr = 0; cur_chr <= (pg_wchar) MAX_SIMPLE_CHR; cur_chr++)
	{
		if ((*probefunc) (cur_chr))
			nmatches++;
		else if (nmatches > 0)
		{
			if (!store_match(pcc, cur_chr - nmatches, nmatches))
				goto out_of_memory;
			nmatches = 0;
		}
	}
	if (nmatches > 0)
		if (!store_match(pcc, cur_chr - nmatches, nmatches))
			goto out_of_memory;

	pcc->next = pg_ctype_cache_list;
	pg_ctype_cache_list = pcc;
	pthread_mutex_unlock(&pg_ctype_cache_lock);
	return &pcc->cv;

out_of_memory:
	free(pcc->cv.chrs);
	free(pcc->cv.ranges);
	free(pcc);
	pthread_mutex_unlock(&pg_ctype_cache_lock);
	return NULL;
}
