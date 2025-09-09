// prosync.c - stream/pack copy like your Bash version, with rsync-like UX.
// License: Apache-2.0 (change if you prefer MIT)
// Build:  gcc -O2 -Wall -Wextra -pedantic -D_GNU_SOURCE -std=gnu99 -o prosync prosync.c
// Requires at runtime: /bin/sh, tar, ssh (for remote), optional gzip/pbzip2/zstd

#define _XOPEN_SOURCE 700
#include <ftw.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <libgen.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

static const char *VERSION = "2025.09.0";
static const long long DEFAULT_THRESHOLD = 5LL * 1024 * 1024 * 1024; // 5GB

typedef enum { CMP_NONE, CMP_GZIP, CMP_PBZIP2, CMP_ZSTD } comp_t;

typedef struct {
  const char *mode;     // "push" | "pull" | "local"
  const char *src;
  const char *dst;
  const char *remote;   // user@host (optional for local)
  long long  threshold; // bytes
  comp_t     comp;
  int        threads;   // for pbzip2/zstd
} cfg_t;

static void die(const char *fmt, ...) {
  va_list ap; va_start(ap, fmt);
  vfprintf(stderr, fmt, ap);
  va_end(ap);
  fputc('\n', stderr);
  exit(1);
}

static void usage(FILE *out) {
  fprintf(out,
    "prosync %s\n\n"
    "Usage:\n"
    "  prosync push  -s SRC -d DST [-r user@host] [--threshold 5GB] [--comp none|gzip|pbzip2|zstd] [-p N]\n"
    "  prosync pull  -s SRC -d DST -r user@host   [--threshold 5GB] [--comp none|gzip|pbzip2|zstd] [-p N]\n"
    "  prosync local -s SRC -d DST                [--threshold 5GB] [--comp none|gzip|pbzip2|zstd] [-p N]\n"
    "\n"
    "Options:\n"
    "  -s, --source PATH       Source path (file or directory) on sending side\n"
    "  -d, --dest PATH         Destination directory on receiving side\n"
    "  -r, --remote user@host  Remote endpoint (omit for local)\n"
    "  --threshold SIZE        e.g. 5GB, 5000MB, 1048576KB, or bytes; default 5GB\n"
    "  --comp {none|gzip|pbzip2|zstd}  Compression (default: none)\n"
    "  -p, --pbthreads N       Threads for pbzip2/zstd (default: 60)\n"
    "  --version               Show version\n",
    VERSION
  );
}

static long long total_size_bytes = 0;
static int size_accum(const char *fpath, const struct stat *sb, int tflag, struct FTW *ftwbuf) {
  (void)fpath; (void)ftwbuf;
  if (tflag == FTW_F) total_size_bytes += sb->st_size;
  return 0;
}

static long long dir_size(const char *path) {
  total_size_bytes = 0;
  if (nftw(path, size_accum, 32, FTW_PHYS) < 0) {
    perror("nftw");
    return -1;
  }
  return total_size_bytes;
}

static int is_dir(const char *p) {
  struct stat st; if (stat(p, &st) != 0) return 0;
  return S_ISDIR(st.st_mode);
}

static long long parse_size(const char *s) {
  if (!s || !*s) return DEFAULT_THRESHOLD;
  char *end = NULL;
  long long n = strtoll(s, &end, 10);
  if (n <= 0) return DEFAULT_THRESHOLD;
  while (*end == ' ') end++;
  if (strncasecmp(end, "gb", 2) == 0) n *= 1024LL*1024LL*1024LL;
  else if (strncasecmp(end, "mb", 2) == 0) n *= 1024LL*1024LL;
  else if (strncasecmp(end, "kb", 2) == 0) n *= 1024LL;
  else if (*end == '\0') /* bytes */ ;
  else {/* unknown suffix */} ;
  return n;
}

static comp_t parse_comp(const char *s) {
  if (!s) return CMP_NONE;
  if (!strcasecmp(s,"none")) return CMP_NONE;
  if (!strcasecmp(s,"gzip")) return CMP_GZIP;
  if (!strcasecmp(s,"pbzip2")) return CMP_PBZIP2;
  if (!strcasecmp(s,"zstd")) return CMP_ZSTD;
  die("Unknown --comp value: %s", s);
  return CMP_NONE;
}

static void ensure_dst_dir(const char *dst) {
  char cmd[4096];
  snprintf(cmd, sizeof(cmd), "mkdir -p -- '%s'", dst);
  int rc = system(cmd);
  if (rc != 0) die("Failed to create destination directory");
}

static void build_local_pipeline(char *buf, size_t bufsz, const cfg_t *c, int use_comp) {
  const char *parent = ".";
  const char *base = c->src;

  char *srcdup = strdup(c->src);
  char *dircopy = strdup(c->src);
  char *basecopy = strdup(c->src);
  if (!srcdup || !dircopy || !basecopy) die("OOM");

  parent = dirname(dircopy);
  base   = basename(basecopy);

  char compw[128] = "";
  char compr[128] = "";

  if (use_comp) {
    switch (c->comp) {
      case CMP_GZIP:   snprintf(compw, sizeof(compw), " | gzip -c");       snprintf(compr,sizeof(compr),"gzip -d -c | "); break;
      case CMP_PBZIP2: snprintf(compw, sizeof(compw), " | pbzip2 -p%d", c->threads); snprintf(compr,sizeof(compr),"pbzip2 -d -p%d -c | ", c->threads); break;
      case CMP_ZSTD:   snprintf(compw, sizeof(compw), " | zstd -c -T%d", c->threads); snprintf(compr,sizeof(compr),"unzstd -c | "); break;
      default: break;
    }
  }

  snprintf(buf, bufsz,
    "set -e; "
    "cd -- '%s'; "
    "tar -cf - -- '%s'%s | %star -xf - -C '%s'",
    parent, base, compw, compr, c->dst
  );

  free(srcdup); free(dircopy); free(basecopy);
}

static void build_push_pipeline(char *buf, size_t bufsz, const cfg_t *c, int use_comp) {
  const char *parent = ".";
  const char *base = c->src;

  char *srcdup = strdup(c->src);
  char *dircopy = strdup(c->src);
  char *basecopy = strdup(c->src);
  if (!srcdup || !dircopy || !basecopy) die("OOM");

  parent = dirname(dircopy);
  base   = basename(basecopy);

  char compw[128] = "";
  char compr[128] = "";
  if (use_comp) {
    switch (c->comp) {
      case CMP_GZIP:   snprintf(compw, sizeof(compw), " | gzip -c");       snprintf(compr,sizeof(compr),"gzip -d -c | "); break;
      case CMP_PBZIP2: snprintf(compw, sizeof(compw), " | pbzip2 -p%d", c->threads); snprintf(compr,sizeof(compr),"pbzip2 -d -p%d -c | ", c->threads); break;
      case CMP_ZSTD:   snprintf(compw, sizeof(compw), " | zstd -c -T%d", c->threads); snprintf(compr,sizeof(compr),"unzstd -c | "); break;
      default: break;
    }
  }

  snprintf(buf, bufsz,
    "set -e; "
    "ssh -T -- '%s' \"mkdir -p -- '%s'\" && "
    "cd -- '%s' && tar -cf - -- '%s'%s | ssh -T -- '%s' \"%star -xf - -C '%s'\"",
    c->remote, c->dst,
    parent, base, compw,
    c->remote, compr, c->dst
  );

  free(srcdup); free(dircopy); free(basecopy);
}

static void build_pull_pipeline(char *buf, size_t bufsz, const cfg_t *c, int use_comp) {
  const char *parent = ".";
  const char *base = c->src;

  char *srcdup = strdup(c->src);
  char *dircopy = strdup(c->src);
  char *basecopy = strdup(c->src);
  if (!srcdup || !dircopy || !basecopy) die("OOM");

  parent = dirname(dircopy);
  base   = basename(basecopy);

  char compw[128] = "";
  char compr[128] = "";
  if (use_comp) {
    switch (c->comp) {
      case CMP_GZIP:   snprintf(compw, sizeof(compw), " | gzip -c");       snprintf(compr,sizeof(compr),"gzip -d -c | "); break;
      case CMP_PBZIP2: snprintf(compw, sizeof(compw), " | pbzip2 -p%d", c->threads); snprintf(compr,sizeof(compr),"pbzip2 -d -p%d -c | ", c->threads); break;
      case CMP_ZSTD:   snprintf(compw, sizeof(compw), " | zstd -c -T%d", c->threads); snprintf(compr,sizeof(compr),"unzstd -c | "); break;
      default: break;
    }
  }

  snprintf(buf, bufsz,
    "set -e; "
    "ssh -T -- '%s' \"cd -- '%s' && tar -cf - -- '%s'%s\" | %star -xf - -C '%s'",
    c->remote, parent, base, compw, compr, c->dst
  );

  free(srcdup); free(dircopy); free(basecopy);
}

static int run_pipeline(const char *cmd) {
  int rc = system(cmd);
  if (rc == -1) {
    perror("system");
    return 127;
  }
  if (WIFEXITED(rc)) return WEXITSTATUS(rc);
  return 128; // signaled or other
}

int main(int argc, char **argv) {
  if (argc < 2) { usage(stderr); return 2; }

  cfg_t c;
  memset(&c, 0, sizeof(c));
  c.mode = argv[1];
  c.threshold = DEFAULT_THRESHOLD;
  c.comp = CMP_NONE;
  c.threads = 60;

  // parse args
  for (int i = 2; i < argc; i++) {
    const char *a = argv[i];
    if (!strcmp(a,"--version")) { printf("%s\n", VERSION); return 0; }
    if (!strcmp(a,"-s") || !strcmp(a,"--source")) { if (++i>=argc) die("Missing value for %s", a); c.src = argv[i]; continue; }
    if (!strcmp(a,"-d") || !strcmp(a,"--dest")) { if (++i>=argc) die("Missing value for %s", a); c.dst = argv[i]; continue; }
    if (!strcmp(a,"-r") || !strcmp(a,"--remote")) { if (++i>=argc) die("Missing value for %s", a); c.remote = argv[i]; continue; }
    if (!strcmp(a,"--threshold")) { if (++i>=argc) die("Missing value for %s", a); c.threshold = parse_size(argv[i]); continue; }
    if (!strcmp(a,"--comp")) { if (++i>=argc) die("Missing value for %s", a); c.comp = parse_comp(argv[i]); continue; }
    if (!strcmp(a,"-p") || !strcmp(a,"--pbthreads")) { if (++i>=argc) die("Missing value for %s", a); c.threads = atoi(argv[i]); if (c.threads<=0) c.threads=1; continue; }
    if (!strcmp(a,"-h") || !strcmp(a,"--help")) { usage(stdout); return 0; }
    die("Unknown option: %s", a);
  }

  if (strcmp(c.mode,"push") && strcmp(c.mode,"pull") && strcmp(c.mode,"local")) {
    usage(stderr); return 2;
  }
  if (!c.src || !c.dst) { usage(stderr); return 2; }
  if (!strcmp(c.mode,"push") || !strcmp(c.mode,"pull")) {
    if (!c.remote || !*c.remote) die("Mode '%s' requires --remote user@host", c.mode);
  }

  // Decide compression based on threshold (dir only); explicit --comp forces compression.
  int use_comp = 0;
  if (is_dir(c.src)) {
    long long sz = dir_size(c.src);
    if (sz < 0) die("Failed to measure directory size");
    use_comp = (sz > c.threshold) ? 1 : 0;
    if (c.comp != CMP_NONE) use_comp = 1;
  } else {
    if (c.comp != CMP_NONE) use_comp = 1;
  }

  ensure_dst_dir(c.dst);

  char cmd[8192];
  if (!strcmp(c.mode,"local")) {
    build_local_pipeline(cmd, sizeof(cmd), &c, use_comp);
  } else if (!strcmp(c.mode,"push")) {
    build_push_pipeline(cmd, sizeof(cmd), &c, use_comp);
  } else {
    build_pull_pipeline(cmd, sizeof(cmd), &c, use_comp);
  }

  fprintf(stderr, "[prosync] executing pipeline:\n%s\n", cmd);
  {
    int rc = run_pipeline(cmd);
    if (rc != 0) {
      fprintf(stderr, "[prosync] failed (rc=%d)\n", rc);
      return rc;
    }
  }
  fprintf(stderr, "[prosync] done.\n");
  return 0;
}
