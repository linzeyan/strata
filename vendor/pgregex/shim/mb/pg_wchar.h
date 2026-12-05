/* strata: pg_wchar, a character as its code point. */
#ifndef STRATA_PG_WCHAR_H
#define STRATA_PG_WCHAR_H
#include <stddef.h>
typedef unsigned int pg_wchar;

/* As Postgres's wchar.c has it: a class name, of ASCII, against the pattern's characters. */
static inline int
pg_char_and_wchar_strncmp(const char *s1, const pg_wchar *s2, size_t n)
{
	for (; n > 0; s1++, s2++, n--)
	{
		if ((pg_wchar) ((unsigned char) *s1) != *s2)
			return (pg_wchar) ((unsigned char) *s1) - *s2;
		if (*s1 == 0)
			return 0;
	}
	return 0;
}
#endif
