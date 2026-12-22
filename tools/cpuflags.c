#include <stdio.h>
#include <cpuid.h>
/* Raw CPUID per-cell feature dump — the PORTABILITY.md evidence source. Every bit is read before
   it is used: executing xgetbv on a CPU without OSXSAVE is itself an illegal instruction (the first
   version of this probe SIGILL'd on core2duo and Nehalem, which told us nothing). */
int main(void) {
    unsigned a, b, c, d;
    __cpuid(1, a, b, c, d);
    int sse = (d >> 25) & 1, sse2 = (d >> 26) & 1;
    int sse3 = (c >> 0) & 1, ssse3 = (c >> 9) & 1, sse41 = (c >> 19) & 1;
    int sse42 = (c >> 20) & 1, popcnt = (c >> 23) & 1, osxsave = (c >> 27) & 1, avx = (c >> 28) & 1;
    unsigned a2 = 0, b2 = 0, c2 = 0, d2 = 0;
    __cpuid_count(7, 0, a2, b2, c2, d2);
    int avx2 = (b2 >> 5) & 1, avx512f = (b2 >> 16) & 1, avx512dq = (b2 >> 17) & 1;
    int avx512bw = (b2 >> 30) & 1, avx512vl = (b2 >> 31) & 1;
    printf("sse=%d sse2=%d sse3=%d ssse3=%d sse4.1=%d sse4.2=%d popcnt=%d avx=%d avx2=%d "
           "avx512f=%d avx512dq=%d avx512bw=%d avx512vl=%d osxsave=%d",
           sse, sse2, sse3, ssse3, sse41, sse42, popcnt, avx, avx2,
           avx512f, avx512dq, avx512bw, avx512vl, osxsave);
    int level = 1;
    if (sse42 && popcnt) level = 2;
    if (osxsave && avx && avx2) level = 3;
    if (level == 3 && avx512f && avx512dq && avx512bw && avx512vl) level = 4;
    printf(" => x86-64-v%d\n", level);
    return 0;
}
